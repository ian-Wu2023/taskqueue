// Command tq-cli is an operator CLI for the taskqueue REST API.
//
//	tq-cli [global flags] <command> [args]
//
//	health                     check API and Redis connectivity
//	stats                      queue depths and live worker count
//	workers                    list live worker processes
//	dlq list [-queue q] [-offset n] [-limit n]
//	dlq retry <id>             move a dead job back to its ready queue
//	enqueue -type t [-payload json] [-queue q] [-delay d] [-max-retries n] [-timeout d] [-id id]
//	job <id>                   show a job
//
// Global flags: -addr (env TQ_API_ADDR), -token (env TQ_API_TOKEN), -json.
package main

import (
	"context"
	"encoding/json"
	"errors"
	"flag"
	"fmt"
	"io"
	"os"
	"os/signal"
	"strings"
	"text/tabwriter"
	"time"

	"github.com/ian-Wu2023/taskqueue/pkg/apiv1"
	"github.com/ian-Wu2023/taskqueue/pkg/client"
)

// Exit codes.
const (
	exitOK    = 0
	exitError = 1 // the API call failed
	exitUsage = 2 // bad command line
)

func main() {
	ctx, stop := signal.NotifyContext(context.Background(), os.Interrupt)
	code := run(ctx, os.Args[1:], os.Stdout, os.Stderr, os.Getenv)
	stop()
	os.Exit(code)
}

const usage = `Usage: tq-cli [global flags] <command> [args]

Commands:
  health                     check API and Redis connectivity
  stats                      queue depths and live worker count
  workers                    list live worker processes
  dlq list [-queue q] [-offset n] [-limit n]
                             list dead-lettered jobs, newest first
  dlq retry <id>             move a dead job back to its ready queue
  enqueue -type t [-payload json] [-queue q] [-delay d | -run-at rfc3339]
          [-max-retries n] [-timeout d] [-id id]
                             submit a job
  job <id>                   show a job

Global flags:
`

// cli carries what every command needs.
type cli struct {
	c      *client.Client
	out    io.Writer
	errOut io.Writer
	asJSON bool
}

// errUsage marks command-line mistakes (exit 2).
var errUsage = errors.New("usage")

func run(ctx context.Context, args []string, stdout, stderr io.Writer, getenv func(string) string) int {
	global := flag.NewFlagSet("tq-cli", flag.ContinueOnError)
	global.SetOutput(stderr)
	addr := global.String("addr", envOr(getenv, "TQ_API_ADDR", "http://localhost:8080"), "API base URL (env TQ_API_ADDR)")
	token := global.String("token", getenv("TQ_API_TOKEN"), "API bearer token (env TQ_API_TOKEN)")
	asJSON := global.Bool("json", false, "print raw JSON instead of tables")
	timeout := global.Duration("timeout", 10*time.Second, "request timeout")
	global.Usage = func() {
		_, _ = fmt.Fprint(stderr, usage)
		global.PrintDefaults()
	}
	if err := global.Parse(args); err != nil {
		if errors.Is(err, flag.ErrHelp) {
			return exitOK
		}
		return exitUsage
	}
	rest := global.Args()
	if len(rest) == 0 {
		global.Usage()
		return exitUsage
	}

	ctx, cancel := context.WithTimeout(ctx, *timeout)
	defer cancel()
	c := &cli{
		c:      client.New(*addr, client.WithToken(*token)),
		out:    stdout,
		errOut: stderr,
		asJSON: *asJSON,
	}

	var err error
	switch cmd, cmdArgs := rest[0], rest[1:]; cmd {
	case "health":
		err = c.health(ctx)
	case "stats":
		err = c.stats(ctx)
	case "workers":
		err = c.workers(ctx)
	case "dlq":
		err = c.dlq(ctx, cmdArgs)
	case "enqueue":
		err = c.enqueue(ctx, cmdArgs)
	case "job":
		err = c.job(ctx, cmdArgs)
	case "help":
		global.Usage()
		return exitOK
	default:
		_, _ = fmt.Fprintf(stderr, "tq-cli: unknown command %q\n\n", cmd)
		global.Usage()
		return exitUsage
	}

	switch {
	case err == nil:
		return exitOK
	case errors.Is(err, errUsage):
		_, _ = fmt.Fprintf(stderr, "tq-cli: %v\n", err)
		return exitUsage
	case errors.Is(err, flag.ErrHelp):
		return exitOK
	default:
		_, _ = fmt.Fprintf(stderr, "tq-cli: %v\n", err)
		return exitError
	}
}

// ---- commands ------------------------------------------------------------------

func (c *cli) health(ctx context.Context) error {
	h, err := c.c.Health(ctx)
	if c.asJSON && h.Status != "" {
		c.printJSON(h)
	} else if h.Status != "" {
		_, _ = fmt.Fprintf(c.out, "api: %s\nredis: %s\n", h.Status, h.Redis)
	}
	return err //nolint:wrapcheck // client errors are already descriptive
}

func (c *cli) stats(ctx context.Context) error {
	s, err := c.c.Stats(ctx)
	if err != nil {
		return err //nolint:wrapcheck // client errors are already descriptive
	}
	if c.asJSON {
		c.printJSON(s)
		return nil
	}
	tw := c.table()
	_, _ = fmt.Fprintln(tw, "QUEUE\tREADY\tPROCESSING\tSCHEDULED\tDEAD")
	for _, q := range s.Queues {
		_, _ = fmt.Fprintf(tw, "%s\t%d\t%d\t%d\t%d\n", q.Queue, q.Ready, q.Processing, q.Scheduled, q.Dead)
	}
	_, _ = fmt.Fprintf(tw, "TOTAL\t%d\t%d\t%d\t%d\n", s.Totals.Ready, s.Totals.Processing, s.Totals.Scheduled, s.Totals.Dead)
	_ = tw.Flush()
	_, _ = fmt.Fprintf(c.out, "\nworkers: %d active (%d draining)\n", s.Workers.Active, s.Workers.Draining)
	return nil
}

func (c *cli) workers(ctx context.Context) error {
	ws, err := c.c.Workers(ctx)
	if err != nil {
		return err //nolint:wrapcheck // client errors are already descriptive
	}
	if c.asJSON {
		c.printJSON(apiv1.Workers{Workers: ws})
		return nil
	}
	if len(ws) == 0 {
		_, _ = fmt.Fprintln(c.out, "no live workers")
		return nil
	}
	tw := c.table()
	_, _ = fmt.Fprintln(tw, "ID\tHOST\tSTATE\tQUEUES\tBUSY\tPROCESSED\tFAILED\tUPTIME\tLAST SEEN")
	for _, w := range ws {
		_, _ = fmt.Fprintf(tw, "%s\t%s\t%s\t%s\t%d/%d\t%d\t%d\t%s\t%s ago\n",
			w.ID, w.Hostname, w.State, strings.Join(w.Queues, ","), w.InFlight, w.Concurrency,
			w.Processed, w.Failed, since(w.StartedAt), since(w.LastSeen))
	}
	return tw.Flush() //nolint:wrapcheck // stdout write error
}

func (c *cli) dlq(ctx context.Context, args []string) error {
	if len(args) == 0 {
		return fmt.Errorf("%w: dlq needs a subcommand: list | retry <id>", errUsage)
	}
	switch args[0] {
	case "list", "ls":
		fs := c.flagSet("dlq list")
		queue := fs.String("queue", "", "only this queue (default: all queues)")
		offset := fs.Int("offset", 0, "skip this many entries")
		limit := fs.Int("limit", 20, "max entries to show")
		if err := parse(fs, args[1:]); err != nil {
			return err
		}
		return c.dlqList(ctx, *queue, *offset, *limit)
	case "retry":
		if len(args) != 2 {
			return fmt.Errorf("%w: dlq retry <id>", errUsage)
		}
		r, err := c.c.RetryDLQ(ctx, args[1])
		if err != nil {
			return err //nolint:wrapcheck // client errors are already descriptive
		}
		if c.asJSON {
			c.printJSON(r)
		} else {
			_, _ = fmt.Fprintf(c.out, "job %s re-enqueued (status: %s)\n", r.ID, r.Status)
		}
		return nil
	default:
		return fmt.Errorf("%w: unknown dlq subcommand %q (want list | retry)", errUsage, args[0])
	}
}

func (c *cli) dlqList(ctx context.Context, queue string, offset, limit int) error {
	d, err := c.c.ListDLQ(ctx, queue, offset, limit)
	if err != nil {
		return err //nolint:wrapcheck // client errors are already descriptive
	}
	if c.asJSON {
		c.printJSON(d)
		return nil
	}
	if len(d.Jobs) == 0 {
		_, _ = fmt.Fprintln(c.out, "dead-letter queue is empty")
		return nil
	}
	tw := c.table()
	_, _ = fmt.Fprintln(tw, "ID\tTYPE\tQUEUE\tRETRIES\tFAILED\tERROR")
	for _, j := range d.Jobs {
		_, _ = fmt.Fprintf(tw, "%s\t%s\t%s\t%d/%d\t%s ago\t%s\n",
			j.ID, j.Type, j.Queue, j.RetryCount, j.MaxRetries, since(j.FailedAt), firstLine(j.Error, 70))
	}
	_ = tw.Flush()
	if len(d.Jobs) == d.Limit {
		_, _ = fmt.Fprintf(c.out, "\n(more may exist: use -offset %d)\n", d.Offset+d.Limit)
	}
	return nil
}

func (c *cli) enqueue(ctx context.Context, args []string) error {
	fs := c.flagSet("enqueue")
	typ := fs.String("type", "", "job type, e.g. email:send (required)")
	payload := fs.String("payload", "{}", "JSON payload")
	queue := fs.String("queue", "", "target queue (default: server default)")
	delay := fs.String("delay", "", "run after this duration, e.g. 30s")
	runAt := fs.String("run-at", "", "run at this RFC 3339 time")
	maxRetries := fs.Int("max-retries", -1, "retry budget (default: server default)")
	timeout := fs.String("timeout", "", "per-attempt execution limit, e.g. 2m")
	id := fs.String("id", "", "explicit job ID (makes the request idempotent)")
	if err := parse(fs, args); err != nil {
		return err
	}
	if *typ == "" {
		return fmt.Errorf("%w: enqueue requires -type", errUsage)
	}
	if !json.Valid([]byte(*payload)) {
		return fmt.Errorf("%w: -payload is not valid JSON", errUsage)
	}

	req := apiv1.EnqueueRequest{
		ID: *id, Type: *typ, Payload: json.RawMessage(*payload), Queue: *queue,
		Delay: *delay, Timeout: *timeout,
	}
	if *maxRetries >= 0 {
		req.MaxRetries = maxRetries
	}
	if *runAt != "" {
		t, err := time.Parse(time.RFC3339, *runAt)
		if err != nil {
			return fmt.Errorf("%w: -run-at must be RFC 3339, e.g. 2026-12-24T09:00:00Z", errUsage)
		}
		req.RunAt = &t
	}

	j, err := c.c.Enqueue(ctx, req)
	if err != nil {
		return err //nolint:wrapcheck // client errors are already descriptive
	}
	if c.asJSON {
		c.printJSON(j)
		return nil
	}
	msg := fmt.Sprintf("enqueued %s (type %s, queue %s, status %s", j.ID, j.Type, j.Queue, j.Status)
	if !j.ScheduledAt.IsZero() {
		msg += ", runs at " + j.ScheduledAt.Local().Format(time.RFC3339)
	}
	_, _ = fmt.Fprintln(c.out, msg+")")
	return nil
}

func (c *cli) job(ctx context.Context, args []string) error {
	if len(args) != 1 {
		return fmt.Errorf("%w: job <id>", errUsage)
	}
	j, err := c.c.GetJob(ctx, args[0])
	if err != nil {
		return err //nolint:wrapcheck // client errors are already descriptive
	}
	c.printJSON(j) // a single job reads best as JSON either way
	return nil
}

// ---- helpers -------------------------------------------------------------------

func (c *cli) flagSet(name string) *flag.FlagSet {
	fs := flag.NewFlagSet(name, flag.ContinueOnError)
	fs.SetOutput(c.errOut)
	return fs
}

// parse runs fs.Parse, classifying failures as usage errors (exit 2) and
// rejecting stray positional arguments.
func parse(fs *flag.FlagSet, args []string) error {
	if err := fs.Parse(args); err != nil {
		if errors.Is(err, flag.ErrHelp) {
			return err //nolint:wrapcheck // sentinel checked by run
		}
		return fmt.Errorf("%w: %s: %w", errUsage, fs.Name(), err)
	}
	if fs.NArg() > 0 {
		return fmt.Errorf("%w: %s: unexpected argument %q", errUsage, fs.Name(), fs.Arg(0))
	}
	return nil
}

func (c *cli) table() *tabwriter.Writer {
	return tabwriter.NewWriter(c.out, 0, 0, 2, ' ', 0)
}

func (c *cli) printJSON(v any) {
	enc := json.NewEncoder(c.out)
	enc.SetIndent("", "  ")
	_ = enc.Encode(v)
}

// since renders a coarse, human-friendly age.
func since(t time.Time) string {
	if t.IsZero() {
		return "?"
	}
	d := time.Since(t)
	switch {
	case d < time.Minute:
		return fmt.Sprintf("%ds", int(d.Seconds()))
	case d < time.Hour:
		return fmt.Sprintf("%dm", int(d.Minutes()))
	case d < 48*time.Hour:
		return fmt.Sprintf("%dh", int(d.Hours()))
	default:
		return fmt.Sprintf("%dd", int(d.Hours()/24))
	}
}

// firstLine trims multi-line errors (e.g. panic stacks) for table display.
func firstLine(s string, max int) string {
	if i := strings.IndexByte(s, '\n'); i >= 0 {
		s = s[:i] + " …"
	}
	if r := []rune(s); len(r) > max {
		s = string(r[:max-1]) + "…"
	}
	return s
}

func envOr(getenv func(string) string, key, def string) string {
	if v := getenv(key); v != "" {
		return v
	}
	return def
}
