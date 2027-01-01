// Package pgserver starts and stops a restored copy with the local Postgres
// programs, for `restore --start` and scheduled test restores.
package pgserver

import (
	"context"
	"errors"
	"fmt"
	"io"
	"os"
	"os/exec"
	"path/filepath"
	"regexp"
	"slices"
	"sort"
	"strconv"
	"strings"
	"time"
)

// Tools finds the Postgres programs; BinDir empty means PATH.
type Tools struct{ BinDir string }

// Path returns the location of a Postgres program.
func (t Tools) Path(name string) (string, error) {
	if t.BinDir != "" {
		name = filepath.Join(t.BinDir, name)
	}
	p, err := exec.LookPath(name)
	if err != nil {
		return "", fmt.Errorf("%s not found: install the Postgres server programs, or set postgres.bin_dir", name)
	}
	return p, nil
}

var versionRe = regexp.MustCompile(`\) (\d+)`)

// CheckVersion fails unless pg_ctl is of the given major version: a data
// directory can only be started by the same one.
func (t Tools) CheckVersion(ctx context.Context, major int) error {
	pgctl, err := t.Path("pg_ctl")
	if err != nil {
		return err
	}
	if _, err := t.Path("pg_controldata"); err != nil {
		return err
	}
	out, err := exec.CommandContext(ctx, pgctl, "--version").Output()
	if err != nil {
		return fmt.Errorf("pg_ctl --version: %w", err)
	}
	m := versionRe.FindSubmatch(out)
	if m == nil || string(m[1]) != strconv.Itoa(major) {
		return fmt.Errorf("this backup needs Postgres %d, but %s is %q: set postgres.bin_dir", major, pgctl, strings.TrimSpace(string(out)))
	}
	return nil
}

// controlData runs pg_controldata and returns its "name: value" lines.
func (t Tools) controlData(ctx context.Context, dir string) (map[string]string, error) {
	path, err := t.Path("pg_controldata")
	if err != nil {
		return nil, err
	}
	cmd := exec.CommandContext(ctx, path, dir)
	cmd.Env = append(os.Environ(), "LC_ALL=C")
	out, err := cmd.Output()
	if err != nil {
		return nil, fmt.Errorf("pg_controldata: %w", err)
	}
	return parseControlData(string(out)), nil
}

func parseControlData(out string) map[string]string {
	m := map[string]string{}
	for _, line := range strings.Split(out, "\n") {
		if k, v, ok := strings.Cut(line, ":"); ok {
			m[strings.TrimSpace(k)] = strings.TrimSpace(v)
		}
	}
	return m
}

// minimums are settings a copy must have at least as high as the original,
// or recovery aborts. They may come from the original's command line, which
// is not part of the backup, but pg_control records them.
func minimums(control map[string]string) map[string]string {
	out := map[string]string{}
	for field, setting := range map[string]string{
		"max_connections setting":      "max_connections",
		"max_worker_processes setting": "max_worker_processes",
		"max_wal_senders setting":      "max_wal_senders",
		"max_prepared_xacts setting":   "max_prepared_transactions",
		"max_locks_per_xact setting":   "max_locks_per_transaction",
	} {
		if v, err := strconv.Atoi(control[field]); err == nil {
			out[setting] = strconv.Itoa(v)
		}
	}
	return out
}

// Options describes the copy to start.
type Options struct {
	DataDir string // absolute
	Port    int
	LogFile string
	Timeout time.Duration // for recovery to finish; 0 = a week

	// Test is a throwaway copy: nobody may log in to it, and it uses little
	// memory.
	Test bool
}

// settings are passed on the command line, so they beat the copied config
// files, which still describe the original server.
func settings(o Options, control map[string]string) map[string]string {
	s := minimums(control)
	for k, v := range map[string]string{
		"port":                            strconv.Itoa(o.Port),
		"listen_addresses":                "127.0.0.1",
		"unix_socket_directories":         "",
		"data_directory":                  o.DataDir,
		"hba_file":                        filepath.Join(o.DataDir, "pg_hba.conf"),
		"ident_file":                      filepath.Join(o.DataDir, "pg_ident.conf"),
		"external_pid_file":               "",
		"logging_collector":               "off", // messages go to LogFile
		"ssl":                             "off", // local only; the certificates may not be here
		"archive_mode":                    "off", // never write into the original's archive
		"max_logical_replication_workers": "0",   // never subscribe to the original's publishers
	} {
		s[k] = v
	}
	if o.Test {
		s["shared_buffers"] = "128MB"
		s["huge_pages"] = "off"
	}
	return s
}

// optionString builds pg_ctl's -o value, which it hands to a shell.
func optionString(s map[string]string) string {
	names := make([]string, 0, len(s))
	for k := range s {
		names = append(names, k)
	}
	sort.Strings(names)
	var parts []string
	for _, k := range names {
		parts = append(parts, "-c "+shellQuote(k+"="+s[k]))
	}
	return strings.Join(parts, " ")
}

func shellQuote(v string) string { return "'" + strings.ReplaceAll(v, "'", `'\''`) + "'" }

// prepareConfig writes the config files a copy cannot start without. Some
// packages (Debian, Ubuntu) keep them outside the data directory.
func prepareConfig(o Options) error {
	// A test copy holds real data: refuse every login.
	hba := "host all all 0.0.0.0/0 reject\nhost all all ::/0 reject\n"
	if !o.Test {
		hba = "host all all 127.0.0.1/32 scram-sha-256\n"
	}
	for name, content := range map[string]string{"postgresql.conf": "", "pg_hba.conf": hba, "pg_ident.conf": ""} {
		p := filepath.Join(o.DataDir, name)
		if _, err := os.Stat(p); err == nil && !(o.Test && name == "pg_hba.conf") {
			continue
		} else if err != nil && !errors.Is(err, os.ErrNotExist) {
			return err
		}
		if err := os.WriteFile(p, []byte(content), 0o600); err != nil {
			return err
		}
	}
	return nil
}

// logTail returns the end of the server log, for error messages.
func logTail(path string) string {
	f, err := os.Open(path)
	if err != nil {
		return ""
	}
	defer f.Close()
	if info, err := f.Stat(); err == nil && info.Size() > 2000 {
		_, _ = f.Seek(-2000, io.SeekEnd)
	}
	data, _ := io.ReadAll(f)
	return strings.TrimSpace(string(data))
}

// Start launches the copy and waits until recovery is over and it is open.
// The server keeps running; call Stop to end it. If ctx is cancelled while
// waiting, the server is left as it is.
func Start(ctx context.Context, t Tools, o Options) error {
	pgctl, err := t.Path("pg_ctl")
	if err != nil {
		return err
	}
	control, err := t.controlData(ctx, o.DataDir)
	if err != nil {
		return err
	}
	if err := prepareConfig(o); err != nil {
		return err
	}
	timeout := o.Timeout
	if timeout <= 0 {
		timeout = 7 * 24 * time.Hour
	}
	ctx, cancel := context.WithTimeout(ctx, timeout)
	defer cancel()
	cmd := exec.CommandContext(ctx, pgctl, "-D", o.DataDir, "-l", o.LogFile, "-w",
		"-t", strconv.Itoa(max(int(timeout/time.Second), 1)), "-o", optionString(settings(o, control)), "start")
	cmd.WaitDelay = 5 * time.Second
	if out, err := cmd.CombinedOutput(); err != nil {
		return fmt.Errorf("Postgres did not start: %v\n%s\n%s", err, strings.TrimSpace(string(out)), logTail(o.LogFile))
	}

	// Hot standby accepts connections before recovery ends: wait for the end.
	for {
		if _, err := os.Stat(filepath.Join(o.DataDir, "recovery.signal")); errors.Is(err, os.ErrNotExist) {
			control, err := t.controlData(ctx, o.DataDir)
			if err == nil && control["Database cluster state"] == "in production" {
				return nil
			}
		}
		if err := exec.CommandContext(ctx, pgctl, "-D", o.DataDir, "status").Run(); err != nil && ctx.Err() == nil {
			return fmt.Errorf("Postgres stopped during recovery:\n%s", logTail(o.LogFile))
		}
		select {
		case <-ctx.Done():
			return fmt.Errorf("recovery did not finish: %w", ctx.Err())
		case <-time.After(time.Second):
		}
	}
}

// Stop ends the server on dir at once. A server that is not running is fine.
func Stop(t Tools, dir string) error {
	pgctl, err := t.Path("pg_ctl")
	if err != nil {
		return err
	}
	ctx, cancel := context.WithTimeout(context.Background(), 2*time.Minute)
	defer cancel()
	out, err := exec.CommandContext(ctx, pgctl, "-D", dir, "-m", "immediate", "-w", "stop").CombinedOutput()
	if err == nil {
		return nil
	}
	// pg_ctl status exits 3 when no server is running, 4 for a bad directory.
	var exit *exec.ExitError
	statusErr := exec.CommandContext(ctx, pgctl, "-D", dir, "status").Run()
	if errors.As(statusErr, &exit) && slices.Contains([]int{3, 4}, exit.ExitCode()) {
		return nil
	}
	return fmt.Errorf("stop Postgres: %v\n%s", err, out)
}
