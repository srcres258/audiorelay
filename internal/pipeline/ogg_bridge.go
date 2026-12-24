package pipeline

import (
	"bytes"
	"encoding/binary"
	"sync"
)

// oggBridge turns multiple same-format Ogg Opus producers into one logical
// Ogg stream. Icecast and late listeners must see one monotonic stream rather
// than a raw concatenation of independent Opus logical streams.
type oggBridge struct {
	mu sync.Mutex

	buffer []byte
	// decided is false until the first producer is identified as Ogg. Non-Ogg
	// publishers retain the historical byte-for-byte behaviour.
	decided  bool
	disabled bool

	producer uint64
	started  bool
	serial   uint32
	nextSeq  uint32
	lastGran uint64

	producerBaseGran   uint64
	producerOutputBase uint64
	producerHasBase    bool
}

func newOggBridge() *oggBridge { return &oggBridge{} }

func (b *oggBridge) beginProducer() uint64 {
	b.mu.Lock()
	defer b.mu.Unlock()
	if b.started {
		// Never combine a partial page from the previous logical producer
		// with the next producer's headers.
		b.buffer = nil
	}
	b.producer++
	b.producerBaseGran = 0
	b.producerOutputBase = 0
	b.producerHasBase = false
	return b.producer
}

func (b *oggBridge) process(producer uint64, input []byte) []byte {
	b.mu.Lock()
	defer b.mu.Unlock()
	if producer != b.producer {
		return nil
	}
	if b.disabled {
		return input
	}

	b.buffer = append(b.buffer, input...)
	if !b.decided {
		if len(b.buffer) < 4 {
			return nil
		}
		if !bytes.Equal(b.buffer[:4], []byte("OggS")) {
			b.decided = true
			b.disabled = true
			output := append([]byte(nil), b.buffer...)
			b.buffer = nil
			return output
		}
		b.decided = true
	}

	var output []byte
	for {
		page, size, ok := parseOggPage(b.buffer)
		if !ok {
			break
		}
		b.buffer = b.buffer[size:]
		if !b.started {
			output = append(output, page...)
			b.started = true
			b.serial = binary.LittleEndian.Uint32(page[14:18])
			b.nextSeq = binary.LittleEndian.Uint32(page[18:22]) + 1
			if granule, valid := oggGranule(page); valid {
				b.lastGran = granule
			}
			continue
		}

		if producer == 1 {
			output = append(output, page...)
			b.nextSeq = binary.LittleEndian.Uint32(page[18:22]) + 1
			if granule, valid := oggGranule(page); valid {
				b.lastGran = granule
			}
			continue
		}
		if isOpusHeaderPage(page) {
			continue
		}
		if granule, valid := oggGranule(page); valid {
			if !b.producerHasBase {
				b.producerBaseGran = granule
				b.producerOutputBase = b.lastGran + 960
				b.producerHasBase = true
			}
			if granule >= b.producerBaseGran {
				granule = b.producerOutputBase + (granule - b.producerBaseGran)
			} else {
				granule = b.lastGran + 960
			}
			if granule <= b.lastGran {
				granule = b.lastGran + 960
			}
			binary.LittleEndian.PutUint64(page[6:14], granule)
			b.lastGran = granule
		}
		binary.LittleEndian.PutUint32(page[14:18], b.serial)
		binary.LittleEndian.PutUint32(page[18:22], b.nextSeq)
		b.nextSeq++
		binary.LittleEndian.PutUint32(page[22:26], 0)
		binary.LittleEndian.PutUint32(page[22:26], oggCRC(page))
		output = append(output, page...)
	}
	return output
}

func parseOggPage(buffer []byte) ([]byte, int, bool) {
	if len(buffer) < 27 || !bytes.Equal(buffer[:4], []byte("OggS")) {
		return nil, 0, false
	}
	segments := int(buffer[26])
	if len(buffer) < 27+segments {
		return nil, 0, false
	}
	payload := 0
	for _, size := range buffer[27 : 27+segments] {
		payload += int(size)
	}
	total := 27 + segments + payload
	if len(buffer) < total {
		return nil, 0, false
	}
	return append([]byte(nil), buffer[:total]...), total, true
}

func oggGranule(page []byte) (uint64, bool) {
	if len(page) < 14 {
		return 0, false
	}
	value := binary.LittleEndian.Uint64(page[6:14])
	return value, value != ^uint64(0)
}

func isOpusHeaderPage(page []byte) bool {
	if len(page) < 27 {
		return false
	}
	return bytes.Contains(page[27:], []byte("OpusHead")) ||
		bytes.Contains(page[27:], []byte("OpusTags"))
}

func oggCRC(page []byte) uint32 {
	var crc uint32
	for _, value := range page {
		crc ^= uint32(value) << 24
		for bit := 0; bit < 8; bit++ {
			if crc&0x80000000 != 0 {
				crc = (crc << 1) ^ 0x04c11db7
			} else {
				crc <<= 1
			}
		}
	}
	return crc
}
