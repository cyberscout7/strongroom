// Command strongroom is the backup client.
package main

import (
	"context"
	"errors"
	"flag"
	"fmt"
	"os"
	"os/signal"
	"strconv"
	"time"

	"github.com/cyberscout7/strongroom/internal/client"
	"github.com/cyberscout7/strongroom/internal/meta"
)

const usage = `usage:
  strongroom backup  -source NAME [-retain-days N] DIR
  strongroom list    [-source NAME]
  strongroom restore (-snapshot ID | -source NAME) DIR    -source restores the latest clean snapshot
  strongroom delete  ID
  strongroom repair
  strongroom gc

STRONGROOM_URL (default http://localhost:8080) and STRONGROOM_TOKEN say where to connect.
backup exits with 3 if the snapshot was stored but looks encrypted by ransomware.`

var errUsage = errors.New(usage)
var errSuspicious = errors.New("snapshot looks encrypted by ransomware")

func main() {
	ctx, stop := signal.NotifyContext(context.Background(), os.Interrupt)
	defer stop()
	err := run(ctx, os.Args[1:])
	switch {
	case err == nil:
	case errors.Is(err, errUsage):
		fmt.Fprintln(os.Stderr, err)
		os.Exit(2)
	case errors.Is(err, errSuspicious):
		os.Exit(3)
	default:
		fmt.Fprintln(os.Stderr, "error:", err)
		os.Exit(1)
	}
}

func run(ctx context.Context, args []string) error {
	if len(args) == 0 {
		return errUsage
	}
	fl := flag.NewFlagSet(args[0], flag.ExitOnError)
	source := fl.String("source", "", "name of the thing being backed up")
	retain := fl.Int("retain-days", 0, "lock the snapshot against deletion for this many days")
	id := fl.Int64("snapshot", 0, "snapshot to restore")
	fl.Parse(args[1:])
	addr := os.Getenv("STRONGROOM_URL")
	if addr == "" {
		addr = "http://localhost:8080"
	}
	c := client.New(addr, os.Getenv("STRONGROOM_TOKEN"))

	switch args[0] {
	case "backup":
		if fl.NArg() != 1 || *source == "" {
			return errUsage
		}
		start := time.Now()
		s, st, err := c.Backup(ctx, fl.Arg(0), *source, *retain)
		if err != nil {
			return err
		}
		fmt.Printf("snapshot %d: %d files, %.1f MiB, uploaded %.1f MiB in %.2fs, locked until %s\n",
			s.ID, st.Files, mib(st.Bytes), mib(st.Uploaded), time.Since(start).Seconds(), s.RetainUntil.Local().Format(time.DateTime))
		if st.Skipped > 0 {
			fmt.Printf("skipped %d entries that are not regular files\n", st.Skipped)
		}
		if s.Verdict.Suspicious {
			fmt.Println("WARNING possible ransomware:", s.Verdict.Reason)
			return errSuspicious
		}
	case "list":
		l, err := c.Snapshots(ctx, *source)
		if err != nil {
			return err
		}
		fmt.Printf("%-6s %-20s %-20s %-20s %7s %10s  %s\n", "ID", "SOURCE", "CREATED", "LOCKED UNTIL", "FILES", "MIB", "STATE")
		for _, s := range l {
			state := "clean"
			if s.Verdict.Suspicious {
				state = "SUSPICIOUS"
			}
			fmt.Printf("%-6d %-20s %-20s %-20s %7d %10.1f  %s\n", s.ID, s.Source, s.CreatedAt.Local().Format(time.DateTime),
				s.RetainUntil.Local().Format(time.DateTime), s.FileCount, mib(s.TotalBytes), state)
		}
	case "restore":
		if fl.NArg() != 1 || (*id == 0) == (*source == "") {
			return errUsage
		}
		start := time.Now()
		var s meta.Snapshot
		var err error
		if *id != 0 {
			s, err = c.Snapshot(ctx, *id)
		} else {
			s, err = c.LatestClean(ctx, *source)
		}
		if err != nil {
			return err
		}
		if err := c.Restore(ctx, s, fl.Arg(0)); err != nil {
			return err
		}
		fmt.Printf("restored snapshot %d: %d files, %.1f MiB in %.2fs, every chunk verified\n",
			s.ID, s.FileCount, mib(s.TotalBytes), time.Since(start).Seconds())
	case "delete":
		n, err := strconv.ParseInt(fl.Arg(0), 10, 64)
		if err != nil {
			return errUsage
		}
		return c.Delete(ctx, n)
	case "repair", "gc":
		do := c.Repair
		if args[0] == "gc" {
			do = c.GC
		}
		out, err := do(ctx)
		if err != nil {
			return err
		}
		fmt.Println(string(out))
	default:
		return errUsage
	}
	return nil
}

func mib(n int64) float64 { return float64(n) / (1 << 20) }
