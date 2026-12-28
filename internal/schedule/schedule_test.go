package schedule

import (
	"context"
	"errors"
	"fmt"
	"math"
	"slices"
	"sync"
	"testing"
)

func eachStore(t *testing.T, test func(*testing.T, *Schedule)) {
	t.Helper()
	t.Run("memory", func(t *testing.T) { test(t, New(&MemoryStorage{})) })
	t.Run("postgres", func(t *testing.T) { test(t, New(testStorage(t))) })
}

func mustAdd(t *testing.T, s *Schedule, times ...string) {
	t.Helper()
	for _, at := range times {
		if err := s.Add(t.Context(), at); err != nil {
			t.Fatalf("Add(%q): %v", at, err)
		}
	}
}

func mustBook(t *testing.T, s *Schedule, at, client string) {
	t.Helper()
	if err := s.Book(t.Context(), at, client); err != nil {
		t.Fatalf("Book(%q, %q): %v", at, client, err)
	}
}

func assertSlots(t *testing.T, s *Schedule, want ...Slot) {
	t.Helper()
	got, err := s.List(t.Context())
	if err != nil {
		t.Fatal(err)
	}
	if !slices.Equal(got, want) {
		t.Fatalf("List = %+v, ждали %+v", got, want)
	}
}

func TestAdd(t *testing.T) {
	eachStore(t, func(t *testing.T, s *Schedule) {
		mustAdd(t, s, "12:00", "09:30", "10:15")
		if err := s.Add(t.Context(), "10:15"); !errors.Is(err, ErrExists) {
			t.Errorf("повторный Add: %v", err)
		}
		for _, at := range []string{"25:00", "10:60", "1000", "9:00", "00:0x", ""} {
			if err := s.Add(t.Context(), at); !errors.Is(err, ErrBadTime) {
				t.Errorf("Add(%q): %v", at, err)
			}
		}
		assertSlots(t, s, Slot{Time: "09:30"}, Slot{Time: "10:15"}, Slot{Time: "12:00"})
	})
}

func TestFill(t *testing.T) {
	eachStore(t, func(t *testing.T, s *Schedule) {
		mustAdd(t, s, "09:30", "09:15", "11:00")
		mustBook(t, s, "09:15", "Анна")
		for _, want := range []int{2, 0} {
			n, err := s.Fill(t.Context(), "09:00", "10:00", 15)
			if err != nil || n != want {
				t.Fatalf("Fill = %d, %v, ждали %d", n, err, want)
			}
			assertSlots(t, s, Slot{Time: "09:00"}, Slot{Time: "09:15", Client: "Анна"},
				Slot{Time: "09:30"}, Slot{Time: "09:45"}, Slot{Time: "11:00"})
		}
	})
}

func TestFillBoundaries(t *testing.T) {
	s := New(&MemoryStorage{})
	n, err := s.Fill(t.Context(), "00:00", "01:01", 30)
	if err != nil || n != 3 {
		t.Fatalf("неполный интервал: %d, %v", n, err)
	}
	n, err = s.Fill(t.Context(), "23:58", "23:59", math.MaxInt)
	if err != nil || n != 1 {
		t.Fatalf("шаг больше интервала: %d, %v", n, err)
	}
	assertSlots(t, s, Slot{Time: "00:00"}, Slot{Time: "00:30"}, Slot{Time: "01:00"}, Slot{Time: "23:58"})
}

func TestFillRejectsInvalidInput(t *testing.T) {
	s := New(&MemoryStorage{})
	mustAdd(t, s, "09:00")
	mustBook(t, s, "09:00", "Анна")
	for _, tt := range []struct {
		from, to string
		step     int
		want     error
	}{
		{"9:00", "10:00", 15, ErrBadTime},
		{"09:00", "24:00", 15, ErrBadTime},
		{"09:00", "09:00", 15, ErrBadRange},
		{"10:00", "09:00", 15, ErrBadRange},
		{"09:00", "10:00", 0, ErrBadStep},
		{"09:00", "10:00", -1, ErrBadStep},
	} {
		n, err := s.Fill(t.Context(), tt.from, tt.to, tt.step)
		if n != 0 || !errors.Is(err, tt.want) {
			t.Errorf("Fill(%q, %q, %d) = %d, %v, ждали 0, %v", tt.from, tt.to, tt.step, n, err, tt.want)
		}
	}
	assertSlots(t, s, Slot{Time: "09:00", Client: "Анна"})
}

func TestFillAtomicity(t *testing.T) {
	eachStore(t, func(t *testing.T, s *Schedule) {
		mustAdd(t, s, "09:00")
		mustBook(t, s, "09:00", "Анна")
		n, err := s.store.Fill(t.Context(), []string{"08:00", "10:99", "11:00"})
		if n != 0 || !errors.Is(err, ErrBadTime) {
			t.Fatalf("пакет с неверным временем: %d, %v", n, err)
		}
		ctx, cancel := context.WithCancel(t.Context())
		cancel()
		n, err = s.Fill(ctx, "08:00", "10:00", 10)
		if n != 0 || !errors.Is(err, context.Canceled) {
			t.Fatalf("отменённый Fill: %d, %v", n, err)
		}
		assertSlots(t, s, Slot{Time: "09:00", Client: "Анна"})
	})
}

func TestConcurrentFill(t *testing.T) {
	eachStore(t, func(t *testing.T, s *Schedule) {
		mustAdd(t, s, "09:30")
		mustBook(t, s, "09:30", "Анна")
		const workers = 8
		added := make(chan int, workers)
		for range workers {
			go func() {
				n, err := s.Fill(t.Context(), "09:00", "10:00", 15)
				if err != nil || (n != 0 && n != 3) {
					t.Errorf("конкурентный Fill: %d, %v", n, err)
				}
				added <- n
			}()
		}
		total := 0
		for range workers {
			total += <-added
		}
		if total != 3 {
			t.Errorf("всего добавлено %d, ждали 3", total)
		}
		assertSlots(t, s, Slot{Time: "09:00"}, Slot{Time: "09:15"},
			Slot{Time: "09:30", Client: "Анна"}, Slot{Time: "09:45"})
	})
}

func TestStorageRejectsEmptyClient(t *testing.T) {
	eachStore(t, func(t *testing.T, s *Schedule) {
		mustAdd(t, s, "10:00")
		for _, client := range []string{"", "  "} {
			if err := s.store.Book(t.Context(), "10:00", client); !errors.Is(err, ErrBadClient) {
				t.Fatalf("пустое имя: %v", err)
			}
		}
		assertSlots(t, s, Slot{Time: "10:00"})
	})
}

func TestBooking(t *testing.T) {
	eachStore(t, func(t *testing.T, s *Schedule) {
		ctx := t.Context()
		mustAdd(t, s, "10:00", "11:00")
		if err := s.Book(ctx, "12:00", "Анна"); !errors.Is(err, ErrNotFound) {
			t.Fatalf("запись в несуществующий слот: %v", err)
		}
		mustBook(t, s, "10:00", "Анна")
		if err := s.Book(ctx, "10:00", "Борис"); !errors.Is(err, ErrTaken) {
			t.Fatalf("повторная запись: %v", err)
		}
		if _, err := s.Move(ctx, "10:00", "12:00"); !errors.Is(err, ErrNotFound) {
			t.Fatalf("перенос в несуществующий слот: %v", err)
		}
		if _, err := s.Move(ctx, "10:00", "10:00"); !errors.Is(err, ErrTaken) {
			t.Fatalf("перенос в тот же слот: %v", err)
		}
		client, err := s.Move(ctx, "10:00", "11:00")
		if err != nil || client != "Анна" {
			t.Fatalf("перенос: %q, %v", client, err)
		}
		assertSlots(t, s, Slot{Time: "10:00"}, Slot{Time: "11:00", Client: "Анна"})
		if _, err := s.Cancel(ctx, "10:00"); !errors.Is(err, ErrNoClient) {
			t.Fatalf("отмена в свободном слоте: %v", err)
		}
		client, err = s.Cancel(ctx, "11:00")
		if err != nil || client != "Анна" {
			t.Fatalf("отмена: %q, %v", client, err)
		}
		assertSlots(t, s, Slot{Time: "10:00"}, Slot{Time: "11:00"})
	})
}

func TestScheduleQueries(t *testing.T) {
	eachStore(t, func(t *testing.T, s *Schedule) {
		ctx := t.Context()
		mustAdd(t, s, "10:00", "10:15", "10:30", "10:31")
		mustBook(t, s, "10:00", "Анна")
		mustBook(t, s, "10:30", "Борис")
		mustBook(t, s, "10:31", "Вера")
		if free, total, err := s.Free(ctx); err != nil || free != 1 || total != 4 {
			t.Fatalf("Free = %d из %d, %v", free, total, err)
		}
		if got, err := s.Next(ctx, "10:15"); err != nil || got != "10:15" {
			t.Fatalf("Next = %q, %v", got, err)
		}
		if _, err := s.Next(ctx, "10:16"); !errors.Is(err, ErrNotFound) {
			t.Fatalf("Next после последнего свободного слота: %v", err)
		}
		got, err := s.Upcoming(ctx, 10*60, 30)
		if err != nil || !slices.Equal(got, []Slot{{Time: "10:30", Client: "Борис"}}) {
			t.Fatalf("Upcoming = %+v, %v", got, err)
		}
	})
}

func TestConcurrentAdd(t *testing.T) {
	s := New(&MemoryStorage{})
	var wg sync.WaitGroup
	for h := range 20 {
		wg.Go(func() {
			if err := s.Add(t.Context(), fmt.Sprintf("%02d:00", h)); err != nil {
				t.Errorf("Add: %v", err)
			}
		})
	}
	wg.Wait()
	if _, total, err := s.Free(t.Context()); err != nil || total != 20 {
		t.Errorf("слотов %d, ждали 20, ошибка %v", total, err)
	}
}
