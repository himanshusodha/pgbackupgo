package restore

import (
	"errors"
	"fmt"
	"os"
	"path/filepath"
	"regexp"
	"slices"
	"sort"
	"strings"

	"github.com/himanshusodha/pgbackupgo/internal/repo"
)

// A tablespace is a directory outside the data directory. The backup has one
// "<oid>.tar" per tablespace, and base.tar has a tablespace_map file saying
// where each was. Restore unpacks them elsewhere, links
// pg_tblspc/<oid> there and rewrites tablespace_map, which Postgres reads
// when it starts.

var (
	tablespaceArchiveRe = regexp.MustCompile(`^[0-9]{1,10}\.tar$`)
	tablespaceLinkRe    = regexp.MustCompile(`^pg_tblspc/[0-9]{1,10}$`)
	oidRe               = regexp.MustCompile(`^[0-9]{1,10}$`)
)

// maxMapFile bounds tablespace_map, which comes from the repository.
const maxMapFile = 1 << 20

// parseTablespaceMap reads "<oid> <path>" lines. A backslash takes the next
// character literally, so paths may contain newlines.
func parseTablespaceMap(data string) (map[string]string, error) {
	out := map[string]string{}
	var line strings.Builder
	escaped := false
	add := func() error {
		text := line.String()
		line.Reset()
		if text == "" {
			return nil
		}
		oid, path, ok := strings.Cut(text, " ")
		if !ok || !oidRe.MatchString(oid) || path == "" || strings.ContainsRune(path, 0) {
			return fmt.Errorf("bad tablespace_map line %q", text)
		}
		out[oid] = path
		return nil
	}
	for i := 0; i < len(data); i++ {
		c := data[i]
		switch {
		case escaped:
			line.WriteByte(c)
			escaped = false
		case c == '\\':
			escaped = true
		case c == '\n' || c == '\r':
			if err := add(); err != nil {
				return nil, err
			}
		default:
			line.WriteByte(c)
		}
	}
	return out, add()
}

func formatTablespaceMap(spaces []extractedSpace) string {
	escape := strings.NewReplacer(`\`, `\\`, "\n", "\\\n", "\r", "\\\r")
	var b strings.Builder
	for _, s := range spaces {
		if s.location != "" {
			fmt.Fprintf(&b, "%s %s\n", s.oid, escape.Replace(s.dir))
		}
	}
	return b.String()
}

func readTablespaceMap(dir string) (map[string]string, error) {
	p := filepath.Join(dir, "tablespace_map")
	info, err := os.Stat(p)
	if errors.Is(err, os.ErrNotExist) {
		return map[string]string{}, nil
	}
	if err != nil {
		return nil, err
	}
	if info.Size() > maxMapFile {
		return nil, errors.New("tablespace_map is implausibly large")
	}
	data, err := os.ReadFile(p)
	if err != nil {
		return nil, err
	}
	return parseTablespaceMap(string(data))
}

// rewriteTablespaceMap points an existing tablespace_map at the new places.
func rewriteTablespaceMap(dir string, spaces []extractedSpace) error {
	p := filepath.Join(dir, "tablespace_map")
	if _, err := os.Stat(p); errors.Is(err, os.ErrNotExist) {
		return nil
	} else if err != nil {
		return err
	}
	return replaceFile(p, formatTablespaceMap(spaces))
}

// linkTablespaces creates pg_tblspc/<oid> links to tablespaces outside dir.
func linkTablespaces(dir string, spaces []extractedSpace) error {
	for _, s := range spaces {
		if s.location == "" {
			continue
		}
		if err := os.MkdirAll(filepath.Join(dir, "pg_tblspc"), 0o700); err != nil {
			return err
		}
		link := filepath.Join(dir, "pg_tblspc", s.oid)
		// An empty directory may be in the way; anything else is an error.
		if err := os.Remove(link); err != nil && !errors.Is(err, os.ErrNotExist) {
			return err
		}
		if err := os.Symlink(s.dir, link); err != nil {
			return err
		}
	}
	// Always rewrite: an entry left pointing at an old location would make
	// Postgres use the original's files.
	return rewriteTablespaceMap(dir, spaces)
}

// inPlace reports whether the manifest says the tablespace lived inside the
// data directory (a relative location).
func inPlace(b *repo.Backup, oid string) bool {
	return slices.ContainsFunc(b.Tablespaces, func(t repo.Tablespace) bool {
		return fmt.Sprint(t.OID) == oid && !filepath.IsAbs(t.Location)
	})
}

// tablespaces decides where each tablespace goes.
type tablespaces struct {
	target  string
	mapping map[string]string // cleaned old location → new directory
	matched map[string]bool
	taken   map[string]string // destination → oid
}

// within reports whether path is dir or inside it.
func within(path, dir string) bool {
	rel, err := filepath.Rel(dir, path)
	return err == nil && rel != ".." && !strings.HasPrefix(rel, ".."+string(filepath.Separator))
}

// newTablespaces checks the mapping. Where the backup records its
// tablespaces, destinations are checked before anything is downloaded.
func newTablespaces(plan *Plan, opts Options) (*tablespaces, error) {
	target, err := filepath.Abs(opts.TargetDir)
	if err != nil {
		return nil, err
	}
	t := &tablespaces{target: target, mapping: map[string]string{}, matched: map[string]bool{}, taken: map[string]string{}}
	for old, dest := range opts.TablespaceMapping {
		if !filepath.IsAbs(old) || !filepath.IsAbs(dest) {
			return nil, fmt.Errorf("tablespace mapping %q=%q: both paths must be absolute", old, dest)
		}
		t.mapping[filepath.Clean(old)] = filepath.Clean(dest)
	}
	for _, s := range plan.Tablespaces {
		if !filepath.IsAbs(s.Location) {
			continue
		}
		dest, err := t.destination(fmt.Sprint(s.OID), s.Location)
		if err != nil {
			return nil, err
		}
		if entries, err := os.ReadDir(dest); err == nil && len(entries) > 0 {
			return nil, fmt.Errorf("tablespace directory %s is not empty; restores never overwrite existing data "+
				"(choose another with --tablespace-mapping %s=NEW)", dest, s.Location)
		} else if err != nil && !errors.Is(err, os.ErrNotExist) {
			return nil, err
		}
	}
	return t, nil
}

// destination returns the directory the tablespace is restored into.
func (t *tablespaces) destination(oid, location string) (string, error) {
	old := filepath.Clean(location)
	dest, mapped := t.mapping[old]
	if mapped {
		t.matched[old] = true
	} else {
		dest = filepath.Join(t.target+"-tablespaces", oid)
	}
	if within(dest, t.target) || within(t.target, dest) {
		return "", fmt.Errorf("tablespace directory %s must be outside the restore directory %s", dest, t.target)
	}
	for other, by := range t.taken {
		if by != oid && (within(dest, other) || within(other, dest)) {
			return "", fmt.Errorf("two tablespaces would share the directory %s", dest)
		}
	}
	t.taken[dest] = oid
	return dest, nil
}

// prepare returns the tablespace's destination, created and empty.
func (t *tablespaces) prepare(oid, location string) (string, error) {
	dest, err := t.destination(oid, location)
	if err != nil {
		return "", err
	}
	if err := prepareEmptyDir(dest); err != nil {
		return "", err
	}
	return dest, os.Chmod(dest, 0o700)
}

// used fails if a mapping matched no tablespace (most likely a typo).
func (t *tablespaces) used() error {
	var unused []string
	for old := range t.mapping {
		if !t.matched[old] {
			unused = append(unused, old)
		}
	}
	if len(unused) > 0 {
		sort.Strings(unused)
		return fmt.Errorf("no tablespace was at %s: check --tablespace-mapping", strings.Join(unused, ", "))
	}
	return nil
}

// ParseMapping reads one "OLD=NEW" argument; "\=" is a literal "=".
func ParseMapping(s string) (old, dest string, err error) {
	var parts []string
	var cur strings.Builder
	for i := 0; i < len(s); i++ {
		switch {
		case s[i] == '\\' && i+1 < len(s) && s[i+1] == '=':
			cur.WriteByte('=')
			i++
		case s[i] == '=':
			parts = append(parts, cur.String())
			cur.Reset()
		default:
			cur.WriteByte(s[i])
		}
	}
	parts = append(parts, cur.String())
	if len(parts) != 2 || !filepath.IsAbs(parts[0]) || !filepath.IsAbs(parts[1]) {
		return "", "", fmt.Errorf("tablespace mapping %q: use /old/path=/new/path", s)
	}
	return parts[0], parts[1], nil
}

// escapeMapping protects "=" in a path given to pg_combinebackup -T.
func escapeMapping(p string) string { return strings.ReplaceAll(p, "=", `\=`) }
