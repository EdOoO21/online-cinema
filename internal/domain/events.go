package domain

import (
	"errors"
	"fmt"
	"time"

	"github.com/google/uuid"
)

type EventType string

const (
	EventViewStarted  EventType = "VIEW_STARTED"
	EventViewFinished EventType = "VIEW_FINISHED"
	EventViewPaused   EventType = "VIEW_PAUSED"
	EventViewResumed  EventType = "VIEW_RESUMED"
	EventLiked        EventType = "LIKED"
	EventSearched     EventType = "SEARCHED"
)

type DeviceType string

const (
	DeviceMobile  DeviceType = "MOBILE"
	DeviceDesktop DeviceType = "DESKTOP"
	DeviceTV      DeviceType = "TV"
	DeviceTablet  DeviceType = "TABLET"
)

type MovieEvent struct {
	EventID         string     `json:"event_id"`
	UserID          string     `json:"user_id"`
	MovieID         string     `json:"movie_id"`
	EventType       EventType  `json:"event_type"`
	Timestamp       time.Time  `json:"timestamp"`
	DeviceType      DeviceType `json:"device_type"`
	SessionID       string     `json:"session_id"`
	ProgressSeconds *int32     `json:"progress_seconds,omitempty"`
}

func (e MovieEvent) Validate() error {
	if e.EventID == "" {
		return errors.New("event_id is required")
	}
	if _, err := uuid.Parse(e.EventID); err != nil {
		return fmt.Errorf("event_id must be uuid: %w", err)
	}
	if e.UserID == "" {
		return errors.New("user_id is required")
	}
	if e.MovieID == "" {
		return errors.New("movie_id is required")
	}
	if !ValidEventType(e.EventType) {
		return fmt.Errorf("event_type %q is not allowed", e.EventType)
	}
	if e.Timestamp.IsZero() {
		return errors.New("timestamp is required")
	}
	if !ValidDeviceType(e.DeviceType) {
		return fmt.Errorf("device_type %q is not allowed", e.DeviceType)
	}
	if e.SessionID == "" {
		return errors.New("session_id is required")
	}
	if e.ProgressSeconds != nil && *e.ProgressSeconds < 0 {
		return errors.New("progress_seconds must be non-negative")
	}
	if e.IsViewEvent() && e.ProgressSeconds == nil {
		return errors.New("progress_seconds is required for view events")
	}

	return nil
}

func (e MovieEvent) IsViewEvent() bool {
	switch e.EventType {
	case EventViewStarted, EventViewFinished, EventViewPaused, EventViewResumed:
		return true
	default:
		return false
	}
}

func ValidEventType(t EventType) bool {
	switch t {
	case EventViewStarted, EventViewFinished, EventViewPaused, EventViewResumed, EventLiked, EventSearched:
		return true
	default:
		return false
	}
}

func ValidDeviceType(t DeviceType) bool {
	switch t {
	case DeviceMobile, DeviceDesktop, DeviceTV, DeviceTablet:
		return true
	default:
		return false
	}
}

func Int32Ptr(v int32) *int32 {
	return &v
}
