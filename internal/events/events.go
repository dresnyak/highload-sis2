package events

import (
	"errors"
	"fmt"
	"strconv"

	"github.com/google/uuid"
	"google.golang.org/protobuf/proto"
	"google.golang.org/protobuf/types/known/timestamppb"

	taskv1 "highload-sis2/gen/tasktracker/v1"
	"highload-sis2/internal/model"
)

const (
	Topic      = "task-events"
	DLQTopic   = "task-events.dlq"
	SchemaName = "tasktracker.v1.TaskEvent"
)

type Event struct {
	ID      uuid.UUID
	Type    taskv1.EventType
	Key     []byte
	Payload []byte
}

func Key(userID int64) []byte {
	return []byte(strconv.FormatInt(userID, 10))
}

func New(typ taskv1.EventType, t model.Task, changedFields []string) (Event, error) {
	id, err := uuid.NewV7()
	if err != nil {
		return Event{}, fmt.Errorf("event id: %w", err)
	}
	msg := &taskv1.TaskEvent{
		EventId:       id.String(),
		Type:          typ,
		UserId:        t.UserID,
		TaskId:        t.ID,
		Version:       t.Version,
		OccurredAt:    timestamppb.New(t.UpdatedAt),
		ChangedFields: changedFields,
		Snapshot:      model.TaskToProto(t),
	}
	payload, err := proto.Marshal(msg)
	if err != nil {
		return Event{}, fmt.Errorf("marshal event: %w", err)
	}
	return Event{ID: id, Type: typ, Key: Key(t.UserID), Payload: payload}, nil
}

var ErrInvalid = errors.New("invalid task event")

func Decode(b []byte) (*taskv1.TaskEvent, error) {
	var ev taskv1.TaskEvent
	if err := proto.Unmarshal(b, &ev); err != nil {
		return nil, fmt.Errorf("%w: %v", ErrInvalid, err)
	}
	if err := Validate(&ev); err != nil {
		return nil, err
	}
	return &ev, nil
}

func Validate(ev *taskv1.TaskEvent) error {
	if _, err := uuid.Parse(ev.GetEventId()); err != nil {
		return fmt.Errorf("%w: event_id: %v", ErrInvalid, err)
	}
	switch ev.GetType() {
	case taskv1.EventType_EVENT_TYPE_CREATED, taskv1.EventType_EVENT_TYPE_UPDATED, taskv1.EventType_EVENT_TYPE_DELETED:
	default:
		return fmt.Errorf("%w: unknown type %v", ErrInvalid, ev.GetType())
	}
	if ev.GetUserId() <= 0 || ev.GetTaskId() <= 0 || ev.GetVersion() <= 0 {
		return fmt.Errorf("%w: user_id, task_id and version must be positive", ErrInvalid)
	}
	if ev.GetOccurredAt() == nil || !ev.GetOccurredAt().IsValid() {
		return fmt.Errorf("%w: occurred_at is missing", ErrInvalid)
	}
	return nil
}

func TypeName(t taskv1.EventType) string {
	switch t {
	case taskv1.EventType_EVENT_TYPE_CREATED:
		return "created"
	case taskv1.EventType_EVENT_TYPE_UPDATED:
		return "updated"
	case taskv1.EventType_EVENT_TYPE_DELETED:
		return "deleted"
	default:
		return "unknown"
	}
}
