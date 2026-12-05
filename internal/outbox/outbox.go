package outbox

import (
	"context"
	"fmt"

	"github.com/jackc/pgx/v5"

	"highload-sis2/internal/events"
)

const qInsert = `
INSERT INTO outbox (event_id, message_key, payload)
VALUES ($1, $2, $3)`

func Insert(ctx context.Context, tx pgx.Tx, ev events.Event) error {
	if _, err := tx.Exec(ctx, qInsert, ev.ID, ev.Key, ev.Payload); err != nil {
		return fmt.Errorf("insert outbox: %w", err)
	}
	return nil
}
