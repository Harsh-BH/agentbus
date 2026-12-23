package store

import (
	"fmt"
	"strings"

	"github.com/staysup/agentbus/event"
)

// TurnsOfKinds is the turn ids, each once, of the events of kinds after seq
// after, up to and with seq upTo. It reads by events_kind(kind, seq), so its
// work follows the events of those kinds in the range, never their data.
func (s *Store) TurnsOfKinds(after, upTo int64, kinds []event.Kind) ([]string, error) {
	if len(kinds) == 0 {
		return nil, nil
	}
	args := make([]any, 0, len(kinds)+2)
	for _, k := range kinds {
		args = append(args, string(k))
	}
	args = append(args, after, upTo)
	rows, err := s.r.Query(`SELECT DISTINCT turn FROM events INDEXED BY events_kind
		WHERE kind IN (?`+strings.Repeat(",?", len(kinds)-1)+`) AND seq > ? AND seq <= ? AND turn <> ''`, args...)
	if err != nil {
		return nil, fmt.Errorf("store: read turns of kinds: %w", err)
	}
	defer rows.Close()
	var out []string
	for rows.Next() {
		var turn string
		if err := rows.Scan(&turn); err != nil {
			return nil, fmt.Errorf("store: read turns of kinds: %w", err)
		}
		out = append(out, turn)
	}
	if err := rows.Err(); err != nil {
		return nil, fmt.Errorf("store: read turns of kinds: %w", err)
	}
	return out, nil
}
