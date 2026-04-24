package kafka

import (
	"bytes"
	"encoding/binary"
	"fmt"
	"time"

	"online-cinema/internal/domain"
)

type MovieEventCodec struct {
	schemaID int
}

func NewMovieEventCodec(schemaID int) *MovieEventCodec {
	return &MovieEventCodec{schemaID: schemaID}
}

func (c *MovieEventCodec) Encode(event domain.MovieEvent) ([]byte, error) {
	if err := event.Validate(); err != nil {
		return nil, err
	}

	eventTypeIndex, ok := eventTypeIndexes[event.EventType]
	if !ok {
		return nil, fmt.Errorf("event_type %q is not in avro schema", event.EventType)
	}
	deviceTypeIndex, ok := deviceTypeIndexes[event.DeviceType]
	if !ok {
		return nil, fmt.Errorf("device_type %q is not in avro schema", event.DeviceType)
	}

	buf := bytes.NewBuffer(make([]byte, 0, 128))
	buf.WriteByte(0)
	_ = binary.Write(buf, binary.BigEndian, int32(c.schemaID))

	writeString(buf, event.EventID)
	writeString(buf, event.UserID)
	writeString(buf, event.MovieID)
	writeInt(buf, int32(eventTypeIndex))
	writeLong(buf, unixMicro(event.Timestamp))
	writeInt(buf, int32(deviceTypeIndex))
	writeString(buf, event.SessionID)
	if event.ProgressSeconds == nil {
		writeLong(buf, 0)
	} else {
		writeLong(buf, 1)
		writeInt(buf, *event.ProgressSeconds)
	}

	return buf.Bytes(), nil
}

var eventTypeIndexes = map[domain.EventType]int{
	domain.EventViewStarted:  0,
	domain.EventViewFinished: 1,
	domain.EventViewPaused:   2,
	domain.EventViewResumed:  3,
	domain.EventLiked:        4,
	domain.EventSearched:     5,
}

var deviceTypeIndexes = map[domain.DeviceType]int{
	domain.DeviceMobile:  0,
	domain.DeviceDesktop: 1,
	domain.DeviceTV:      2,
	domain.DeviceTablet:  3,
}

func unixMicro(t time.Time) int64 {
	utc := t.UTC()
	return utc.Unix()*1_000_000 + int64(utc.Nanosecond())/1_000
}

func writeString(buf *bytes.Buffer, value string) {
	writeLong(buf, int64(len(value)))
	buf.WriteString(value)
}

func writeInt(buf *bytes.Buffer, value int32) {
	writeLong(buf, int64(value))
}

func writeLong(buf *bytes.Buffer, value int64) {
	encoded := uint64(value<<1) ^ uint64(value>>63)
	for encoded >= 0x80 {
		buf.WriteByte(byte(encoded) | 0x80)
		encoded >>= 7
	}
	buf.WriteByte(byte(encoded))
}
