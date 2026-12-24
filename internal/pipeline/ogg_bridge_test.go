package pipeline

import (
	"bytes"
	"encoding/binary"
	"testing"
)

func TestOggBridgeKeepsOneLogicalStreamAcrossProducers(t *testing.T) {
	t.Parallel()

	bridge := newOggBridge()
	first := bridge.beginProducer()
	firstInput := append(
		makeOggPage(0x02, 0, 7, 0, []byte("OpusHead")),
		makeOggPage(0, 0, 7, 1, []byte("OpusTags"))...,
	)
	firstInput = append(firstInput, makeOggPage(0, 960, 7, 2, []byte("first"))...)
	firstOutput := bridge.process(first, firstInput)
	if !bytes.Contains(firstOutput, []byte("OpusHead")) || !bytes.Contains(firstOutput, []byte("OpusTags")) {
		t.Fatal("first producer output lost Opus headers")
	}

	second := bridge.beginProducer()
	secondInput := append(
		makeOggPage(0x02, 0, 99, 0, []byte("OpusHead")),
		makeOggPage(0, 0, 99, 1, []byte("OpusTags"))...,
	)
	secondInput = append(secondInput, makeOggPage(0, 960, 99, 2, []byte("second"))...)
	secondOutput := bridge.process(second, secondInput)
	if bytes.Contains(secondOutput, []byte("OpusHead")) || bytes.Contains(secondOutput, []byte("OpusTags")) {
		t.Fatal("second producer output repeated Opus headers")
	}

	page, _, ok := parseOggPage(secondOutput)
	if !ok {
		t.Fatal("second producer output has no Ogg page")
	}
	if got := binary.LittleEndian.Uint32(page[14:18]); got != 7 {
		t.Errorf("serial = %d, want 7", got)
	}
	if got := binary.LittleEndian.Uint32(page[18:22]); got != 3 {
		t.Errorf("sequence = %d, want 3", got)
	}
	if got := binary.LittleEndian.Uint64(page[6:14]); got <= 960 {
		t.Errorf("granule position = %d, want it to advance beyond 960", got)
	}
	stored := binary.LittleEndian.Uint32(page[22:26])
	page[22], page[23], page[24], page[25] = 0, 0, 0, 0
	if got := oggCRC(page); got != stored {
		t.Errorf("rewritten page CRC = %#x, want stored %#x", stored, got)
	}
}

func TestOggBridgePassesThroughNonOggBytes(t *testing.T) {
	t.Parallel()

	bridge := newOggBridge()
	producer := bridge.beginProducer()
	input := []byte("not an Ogg stream")
	if got := bridge.process(producer, input); !bytes.Equal(got, input) {
		t.Errorf("pass-through output = %q, want %q", got, input)
	}
}

func makeOggPage(headerType byte, granule uint64, serial, sequence uint32, payload []byte) []byte {
	page := make([]byte, 27+1+len(payload))
	copy(page[:4], "OggS")
	page[4] = 0
	page[5] = headerType
	binary.LittleEndian.PutUint64(page[6:14], granule)
	binary.LittleEndian.PutUint32(page[14:18], serial)
	binary.LittleEndian.PutUint32(page[18:22], sequence)
	page[26] = 1
	page[27] = byte(len(payload))
	copy(page[28:], payload)
	binary.LittleEndian.PutUint32(page[22:26], oggCRC(page))
	return page
}
