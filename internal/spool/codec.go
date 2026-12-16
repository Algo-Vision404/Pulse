package spool

import (
	"encoding/binary"
	"fmt"
	"hash/crc32"
	"io"
	"math"
	"sort"
	"time"

	"github.com/kop/pulse/internal/collector"
)

const (
	recordMagic      = "PLS\x01"
	recordHeaderSize = 20
	maxBatchPayload  = 64 * 1024 * 1024 // 64 MiB safety cap on a single record
)

var crc32cTable = crc32.MakeTable(crc32.Castagnoli)

// encodeSamples serializes a slice of collector.Sample into a compact binary payload.
// Format:
//
//	[count: uint32]
//	For each sample:
//	  [nameLen: uint16][name]
//	  [type: uint8] (1 = gauge, 2 = counter, 0 = unknown)
//	  [valueBits: uint64]
//	  [timestampUnixNano: int64]
//	  [labelCount: uint16]
//	  For each sorted label:
//	    [keyLen: uint16][key][valLen: uint16][val]
func encodeSamples(samples []collector.Sample) ([]byte, error) {
	buf := make([]byte, 0, len(samples)*64+4)
	buf = binary.BigEndian.AppendUint32(buf, uint32(len(samples)))

	for i, s := range samples {
		if len(s.Name) == 0 || len(s.Name) > math.MaxUint16 {
			return nil, fmt.Errorf("sample[%d]: invalid metric name length %d", i, len(s.Name))
		}
		buf = binary.BigEndian.AppendUint16(buf, uint16(len(s.Name)))
		buf = append(buf, s.Name...)

		buf = append(buf, encodeMetricType(s.Type))
		buf = binary.BigEndian.AppendUint64(buf, math.Float64bits(s.Value))
		buf = binary.BigEndian.AppendUint64(buf, uint64(s.Timestamp.UTC().UnixNano()))

		if len(s.Labels) > math.MaxUint16 {
			return nil, fmt.Errorf("sample[%d]: too many labels (%d)", i, len(s.Labels))
		}
		keys := make([]string, 0, len(s.Labels))
		for k := range s.Labels {
			keys = append(keys, k)
		}
		sort.Strings(keys)

		buf = binary.BigEndian.AppendUint16(buf, uint16(len(keys)))
		for _, k := range keys {
			v := s.Labels[k]
			if len(k) > math.MaxUint16 || len(v) > math.MaxUint16 {
				return nil, fmt.Errorf("sample[%d]: label %q exceeds max length", i, k)
			}
			buf = binary.BigEndian.AppendUint16(buf, uint16(len(k)))
			buf = append(buf, k...)
			buf = binary.BigEndian.AppendUint16(buf, uint16(len(v)))
			buf = append(buf, v...)
		}
	}

	return buf, nil
}

func decodeSamples(data []byte) ([]collector.Sample, error) {
	if len(data) < 4 {
		return nil, fmt.Errorf("corrupt batch payload: length %d < 4", len(data))
	}
	count := int(binary.BigEndian.Uint32(data[:4]))
	pos := 4

	samples := make([]collector.Sample, 0, min(count, 1024))
	for i := 0; i < count; i++ {
		name, nextPos, err := readString16(data, pos)
		if err != nil {
			return nil, fmt.Errorf("sample[%d] name: %w", i, err)
		}
		pos = nextPos

		if pos+1+8+8+2 > len(data) {
			return nil, io.ErrUnexpectedEOF
		}
		metricType := decodeMetricType(data[pos])
		pos++

		value := math.Float64frombits(binary.BigEndian.Uint64(data[pos : pos+8]))
		pos += 8

		tsNano := int64(binary.BigEndian.Uint64(data[pos : pos+8]))
		pos += 8

		labelCount := int(binary.BigEndian.Uint16(data[pos : pos+2]))
		pos += 2

		labels := make(map[string]string, labelCount)
		for j := 0; j < labelCount; j++ {
			var k, v string
			k, pos, err = readString16(data, pos)
			if err != nil {
				return nil, fmt.Errorf("sample[%d] label[%d] key: %w", i, j, err)
			}
			v, pos, err = readString16(data, pos)
			if err != nil {
				return nil, fmt.Errorf("sample[%d] label[%d] val: %w", i, j, err)
			}
			labels[k] = v
		}

		samples = append(samples, collector.Sample{
			Name:      name,
			Type:      metricType,
			Value:     value,
			Timestamp: time.Unix(0, tsNano).UTC(),
			Labels:    labels,
		})
	}

	if pos != len(data) {
		return nil, fmt.Errorf("corrupt batch payload: %d trailing bytes", len(data)-pos)
	}
	return samples, nil
}

func readString16(data []byte, pos int) (string, int, error) {
	if pos+2 > len(data) {
		return "", 0, io.ErrUnexpectedEOF
	}
	n := int(binary.BigEndian.Uint16(data[pos : pos+2]))
	pos += 2
	if pos+n > len(data) {
		return "", 0, io.ErrUnexpectedEOF
	}
	return string(data[pos : pos+n]), pos + n, nil
}

func encodeMetricType(t collector.MetricType) byte {
	switch t {
	case collector.MetricGauge:
		return 1
	case collector.MetricCounter:
		return 2
	default:
		return 0
	}
}

func decodeMetricType(b byte) collector.MetricType {
	switch b {
	case 1:
		return collector.MetricGauge
	case 2:
		return collector.MetricCounter
	default:
		return ""
	}
}

// buildRecordFrame wraps payload in a 20-byte dual-CRC32C header:
//
//	[0..4)   Magic+Ver: "PLS\x01"
//	[4..8)   SampleCount (uint32 BE)
//	[8..12)  PayloadLen (uint32 BE)
//	[12..16) HeaderCRC32C (CRC32C of [0..12))
//	[16..20) PayloadCRC32C (CRC32C of payload)
//	[20..)   Payload
func buildRecordFrame(sampleCount int, payload []byte) []byte {
	frame := make([]byte, recordHeaderSize+len(payload))
	copy(frame[0:4], recordMagic)
	binary.BigEndian.PutUint32(frame[4:8], uint32(sampleCount))
	binary.BigEndian.PutUint32(frame[8:12], uint32(len(payload)))

	headerCRC := crc32.Checksum(frame[0:12], crc32cTable)
	binary.BigEndian.PutUint32(frame[12:16], headerCRC)

	payloadCRC := crc32.Checksum(payload, crc32cTable)
	binary.BigEndian.PutUint32(frame[16:20], payloadCRC)

	copy(frame[recordHeaderSize:], payload)
	return frame
}

type parsedHeader struct {
	sampleCount uint32
	payloadLen  uint32
	payloadCRC  uint32
}

func parseRecordHeader(hdr []byte) (parsedHeader, error) {
	if len(hdr) != recordHeaderSize {
		return parsedHeader{}, io.ErrUnexpectedEOF
	}
	if string(hdr[0:4]) != recordMagic {
		return parsedHeader{}, fmt.Errorf("invalid record magic %x", hdr[0:4])
	}
	wantHeaderCRC := binary.BigEndian.Uint32(hdr[12:16])
	gotHeaderCRC := crc32.Checksum(hdr[0:12], crc32cTable)
	if wantHeaderCRC != gotHeaderCRC {
		return parsedHeader{}, fmt.Errorf("header CRC mismatch: got %#x want %#x", gotHeaderCRC, wantHeaderCRC)
	}
	payloadLen := binary.BigEndian.Uint32(hdr[8:12])
	if payloadLen == 0 || payloadLen > maxBatchPayload {
		return parsedHeader{}, fmt.Errorf("invalid payload length %d", payloadLen)
	}
	return parsedHeader{
		sampleCount: binary.BigEndian.Uint32(hdr[4:8]),
		payloadLen:  payloadLen,
		payloadCRC:  binary.BigEndian.Uint32(hdr[16:20]),
	}, nil
}
