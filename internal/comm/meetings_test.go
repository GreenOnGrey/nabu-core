package comm

import (
	"os"
	"testing"
)

// FTR.NAB.MEM-0002 R1, tech §3.1: the exact duplicate compares the words after normalization: case, «ё», punctuation
// and extra spaces do not make a second promise.
func TestMEM2NormalizeCommitment(t *testing.T) {
	same := []string{"Прислать смету до пятницы", "прислать смету до пятницы!", "  Прислать   смету, до пятницы.  ", "ПРИСЛАТЬ СМЕТУ ДО ПЯТНИЦЫ"}
	for _, s := range same {
		if got := commitText(s); got != "прислать смету до пятницы" {
			t.Fatalf("%q: %q", s, got)
		}
	}
	if commitText("Прислать смету") == commitText("Прислать отчёт") {
		t.Fatal("different promises are the same")
	}
	if commitText("пришлю ёлку") != commitText("пришлю елку") {
		t.Fatal("ё and е are different")
	}
}

// FTR.NAB.MEM-0002 R5: the filter takes the third direction and a list of them.
func TestMEM2Directions(t *testing.T) {
	for _, c := range []struct {
		in   string
		want int
	}{
		{"", 0}, {"mine", 1}, {"subordinate", 1}, {"mine,subordinate", 2}, {"mine, mine", 1},
	} {
		got, err := directions(c.in)
		if err != nil || len(got) != c.want {
			t.Fatalf("%q: %v %v", c.in, got, err)
		}
	}
	if _, err := directions("theirs,subordinate,bogus"); err == nil {
		t.Fatal("an unknown direction is accepted")
	}
}

// FTR.NAB.MEM-0003 R1: a WAV header gives the duration before the file reaches the space.
func TestMEM3WAVSeconds(t *testing.T) {
	f, err := os.CreateTemp(t.TempDir(), "*.wav")
	if err != nil {
		t.Fatal(err)
	}
	defer f.Close()
	// 8000 bytes a second, 3 seconds of data
	h := make([]byte, 44)
	copy(h, "RIFF")
	copy(h[8:], "WAVE")
	copy(h[12:], "fmt ")
	h[16] = 16
	h[20] = 1 // PCM
	h[22] = 1 // mono
	h[24] = 0x40
	h[25] = 0x1f // 8000 Hz
	h[28] = 0x40
	h[29] = 0x1f // 8000 bytes a second
	copy(h[36:], "data")
	h[40] = 0xc0
	h[41] = 0x5d // 24000 bytes
	if _, err := f.Write(append(h, make([]byte, 24000)...)); err != nil {
		t.Fatal(err)
	}
	if _, err := f.Seek(0, 0); err != nil {
		t.Fatal(err)
	}
	if got := wavSeconds(f); got != 3 {
		t.Fatalf("duration %d", got)
	}
}

// FTR.NAB.MEM-0003 R5: the model's JSON becomes proposals with «должен я» or «должен человек», the code fence is
// tolerated.
func TestMEM3ParseMeetingResult(t *testing.T) {
	raw := "```json\n{\"title\":\"Планёрка\",\"summary\":\"Решили смету\",\"topics\":[\"Смета\"],\"commitments\":[" +
		"{\"text\":\"прислать смету\",\"direction\":\"mine\",\"due\":\"2026-11-20\",\"at\":42}," +
		"{\"text\":\"согласовать\",\"direction\":\"subordinate\",\"personName\":\"Мария\",\"at\":90}]}\n```"
	r, err := parseMeetingResult(raw)
	if err != nil {
		t.Fatal(err)
	}
	if r.Title != "Планёрка" || len(r.Proposals) != 2 {
		t.Fatalf("%+v", r)
	}
	if r.Proposals[0].Owe != Mine || r.Proposals[0].Due != "2026-11-20" || r.Proposals[0].At != 42 {
		t.Fatalf("first %+v", r.Proposals[0])
	}
	if r.Proposals[1].Owe != "person" || !r.Proposals[1].Subordinate || r.Proposals[1].PersonName != "Мария" {
		t.Fatalf("second %+v", r.Proposals[1])
	}
}

// FTR.NAB.MEM-0003 tech §5.3: a long transcript is cut into overlapping parts.
func TestMEM3ChunkRunes(t *testing.T) {
	parts := chunkRunes("0123456789", 4, 1)
	if len(parts) != 3 || parts[0] != "0123" || parts[1] != "3456" || parts[2] != "6789" {
		t.Fatalf("%q", parts)
	}
}
