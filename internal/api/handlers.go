package api

import (
	"cmp"
	"context"
	"crypto/subtle"
	"fmt"
	"net/http"
	"slices"
	"strconv"
	"time"

	"github.com/ian-Wu2023/taskqueue/internal/queue"
	"github.com/ian-Wu2023/taskqueue/pkg/apiv1"
	"github.com/ian-Wu2023/taskqueue/pkg/job"
)

func (s *Server) health(w http.ResponseWriter, r *http.Request) {
	ctx, cancel := context.WithTimeout(r.Context(), 2*time.Second)
	defer cancel()
	if err := s.b.Ping(ctx); err != nil {
		writeJSON(w, http.StatusServiceUnavailable, apiv1.Health{Status: "unavailable", Redis: err.Error()})
		return
	}
	writeJSON(w, http.StatusOK, apiv1.Health{Status: "ok", Redis: "ok"})
}

func (s *Server) stats(w http.ResponseWriter, r *http.Request) {
	ctx := r.Context()
	queues, err := s.b.Queues(ctx)
	if err != nil {
		s.fail(w, r, err)
		return
	}
	out := apiv1.Stats{Queues: make([]apiv1.QueueStats, 0, len(queues))}
	for _, q := range queues {
		st, err := s.b.Stats(ctx, q)
		if err != nil {
			s.fail(w, r, err)
			return
		}
		qs := apiv1.QueueStats{Queue: q, Ready: st.Pending, Processing: st.Active, Scheduled: st.Scheduled, Dead: st.Dead}
		out.Queues = append(out.Queues, qs)
		out.Totals.Ready += qs.Ready
		out.Totals.Processing += qs.Processing
		out.Totals.Scheduled += qs.Scheduled
		out.Totals.Dead += qs.Dead
	}
	workers, err := s.b.ListWorkers(ctx)
	if err != nil {
		s.fail(w, r, err)
		return
	}
	out.Workers.Active = len(workers)
	for _, wk := range workers {
		if wk.State == queue.WorkerDraining {
			out.Workers.Draining++
		}
	}
	writeJSON(w, http.StatusOK, out)
}

func (s *Server) workers(w http.ResponseWriter, r *http.Request) {
	ws, err := s.b.ListWorkers(r.Context())
	if err != nil {
		s.fail(w, r, err)
		return
	}
	out := apiv1.Workers{Workers: make([]apiv1.Worker, 0, len(ws))}
	for _, wk := range ws {
		out.Workers = append(out.Workers, apiv1.Worker(wk))
	}
	writeJSON(w, http.StatusOK, out)
}

func (s *Server) listDLQ(w http.ResponseWriter, r *http.Request) {
	q := r.URL.Query()
	offset, err := intParam(q.Get("offset"), 0)
	if err != nil || offset < 0 {
		writeError(w, http.StatusBadRequest, "offset must be a non-negative integer")
		return
	}
	limit, err := intParam(q.Get("limit"), DefaultDLQLimit)
	if err != nil || limit < 1 || limit > MaxDLQLimit {
		writeError(w, http.StatusBadRequest, fmt.Sprintf("limit must be between 1 and %d", MaxDLQLimit))
		return
	}

	ctx := r.Context()
	queueName := q.Get("queue")
	var jobs []*job.Job
	if queueName != "" {
		jobs, err = s.b.ListDead(ctx, queueName, offset, limit)
	} else {
		jobs, err = s.listDeadAllQueues(ctx, offset, limit)
	}
	if err != nil {
		s.fail(w, r, err)
		return
	}

	out := apiv1.DLQ{Queue: queueName, Offset: offset, Limit: limit, Jobs: make([]apiv1.DeadJob, 0, len(jobs))}
	for _, j := range jobs {
		out.Jobs = append(out.Jobs, apiv1.DeadJob{
			ID: j.ID, Type: j.Type, Queue: j.Queue, Payload: j.Payload,
			Error: j.LastError, FailedAt: j.FailedAt,
			RetryCount: j.RetryCount, MaxRetries: j.MaxRetries, CreatedAt: j.CreatedAt,
		})
	}
	writeJSON(w, http.StatusOK, out)
}

// listDeadAllQueues merges every queue's DLQ newest-first. Each queue is
// read only up to offset+limit entries: the requested page can't need more.
func (s *Server) listDeadAllQueues(ctx context.Context, offset, limit int) ([]*job.Job, error) {
	queues, err := s.b.Queues(ctx)
	if err != nil {
		return nil, err //nolint:wrapcheck // mapped by fail()
	}
	var all []*job.Job
	for _, q := range queues {
		js, err := s.b.ListDead(ctx, q, 0, offset+limit)
		if err != nil {
			return nil, err //nolint:wrapcheck // mapped by fail()
		}
		all = append(all, js...)
	}
	slices.SortStableFunc(all, func(a, b *job.Job) int {
		return cmp.Or(b.FailedAt.Compare(a.FailedAt), cmp.Compare(a.ID, b.ID))
	})
	if offset >= len(all) {
		return nil, nil
	}
	return all[offset:min(offset+limit, len(all))], nil
}

func (s *Server) retryDLQ(w http.ResponseWriter, r *http.Request) {
	id := r.PathValue("id")
	if err := s.b.RetryDead(r.Context(), id); err != nil {
		s.fail(w, r, err)
		return
	}
	writeJSON(w, http.StatusOK, apiv1.RetryResult{ID: id, Status: job.StatusPending})
}

func (s *Server) enqueue(w http.ResponseWriter, r *http.Request) {
	var req apiv1.EnqueueRequest
	if err := s.decodeJSON(w, r, &req); err != nil {
		writeError(w, http.StatusBadRequest, err.Error())
		return
	}
	j, err := buildJob(req)
	if err != nil {
		writeError(w, http.StatusBadRequest, err.Error())
		return
	}
	if err := s.b.Enqueue(r.Context(), j); err != nil {
		s.fail(w, r, err)
		return
	}
	w.Header().Set("Location", "/jobs/"+j.ID)
	writeJSON(w, http.StatusCreated, j)
}

func buildJob(req apiv1.EnqueueRequest) (*job.Job, error) {
	if req.Type == "" {
		return nil, job.ErrMissingType
	}
	var opts []job.Option
	if req.Queue != "" {
		opts = append(opts, job.WithQueue(req.Queue))
	}
	if req.MaxRetries != nil {
		opts = append(opts, job.WithMaxRetries(*req.MaxRetries))
	}
	switch {
	case req.Delay != "" && req.RunAt != nil:
		return nil, fmt.Errorf("set at most one of delay and run_at")
	case req.Delay != "":
		d, err := time.ParseDuration(req.Delay)
		if err != nil || d < 0 {
			return nil, fmt.Errorf("delay must be a non-negative duration like \"30s\"")
		}
		opts = append(opts, job.WithDelay(d))
	case req.RunAt != nil:
		opts = append(opts, job.WithRunAt(*req.RunAt))
	}
	if req.Timeout != "" {
		d, err := time.ParseDuration(req.Timeout)
		if err != nil || d <= 0 {
			return nil, fmt.Errorf("timeout must be a positive duration like \"2m\"")
		}
		opts = append(opts, job.WithTimeout(d))
	}

	payload := req.Payload
	if len(payload) == 0 {
		payload = []byte("{}")
	}
	j, err := job.New(req.Type, payload, opts...)
	if err != nil {
		return nil, fmt.Errorf("invalid job: %w", err)
	}
	if req.ID != "" {
		j.ID = req.ID
	}
	return j, nil
}

func (s *Server) getJob(w http.ResponseWriter, r *http.Request) {
	j, err := s.b.Get(r.Context(), r.PathValue("id"))
	if err != nil {
		s.fail(w, r, err)
		return
	}
	writeJSON(w, http.StatusOK, j)
}

func intParam(v string, def int) (int, error) {
	if v == "" {
		return def, nil
	}
	return strconv.Atoi(v) //nolint:wrapcheck // caller reports a friendly message
}

func constantTimeEqual(a, b string) bool {
	return subtle.ConstantTimeCompare([]byte(a), []byte(b)) == 1
}
