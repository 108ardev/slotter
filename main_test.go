package main

import (
	"slices"
	"strings"
	"testing"
	"time"

	"slotter/internal/schedule"
)

func runSession(t *testing.T, input string, want []schedule.Slot) string {
	t.Helper()
	s := schedule.New(&schedule.MemoryStorage{})
	var out strings.Builder
	ctx := t.Context()
	done := make(chan error, 1)
	go func() { done <- run(ctx, s, strings.NewReader(input), &out) }()
	select {
	case err := <-done:
		if err != nil {
			t.Fatal(err)
		}
	case <-time.After(2 * time.Second):
		t.Fatal("цикл команд не завершился")
	}
	got, err := s.List(ctx)
	if err != nil {
		t.Fatal(err)
	}
	if !slices.Equal(got, want) {
		t.Fatalf("слоты: %+v, ждали %+v\n%s", got, want, out.String())
	}
	return out.String()
}

func TestRunFillPreservesBookingsAndStopsAtExit(t *testing.T) {
	out := runSession(t, `Иван
add 08:45
fill 09:00 10:00 15
book 09:15 Анна
fill 09:00 10:00 15
list
free
next 09:15
exit
add 12:00
`, []schedule.Slot{
		{Time: "08:45"},
		{Time: "09:00"},
		{Time: "09:15", Client: "Анна"},
		{Time: "09:30"},
		{Time: "09:45"},
	})
	for _, want := range []string{
		"Добавлено слотов: 4",
		"Добавлено слотов: 0",
		"08:45 свободно\n09:00 свободно\n09:15 Анна\n09:30 свободно\n09:45 свободно",
		"Свободно: 4 из 5",
		"Ближайший свободный: 09:30",
	} {
		if !strings.Contains(out, want) {
			t.Errorf("в выводе нет %q:\n%s", want, out)
		}
	}
}

func TestRunRejectsMalformedLinesAndStopsAtEOF(t *testing.T) {
	out := runSession(t, `Иван
fill 09:00 10:00
add 10:00
book 10:00
add 10:15
fill 11:00 12:00 abc
book 10:15 Анна
move 10:15
add 10:30
book 10:30`, []schedule.Slot{
		{Time: "10:00"},
		{Time: "10:15", Client: "Анна"},
		{Time: "10:30"},
	})
	if strings.Count(out, "Записал на ") != 1 {
		t.Errorf("ожидалась только запись Анны:\n%s", out)
	}
}

func TestRunReportsErrorsAndContinues(t *testing.T) {
	out := runSession(t, `Иван
fill 09:00 10:00 0
fill 09:00 10:00 30
add 09:00
book 09:00 Анна
move 09:00 09:30
next 09:30
cancel 09:30
next 9:00
exit
`, []schedule.Slot{{Time: "09:00"}, {Time: "09:30"}})
	for _, want := range []string{
		schedule.ErrBadStep.Error(),
		"Слот 09:00 уже есть",
		"Перенес на 09:30: Анна (было 09:00)",
		"После 09:30 свободных слотов нет",
		"Отменил запись на 09:30: Анна",
		"Неверное время: 9:00",
	} {
		if !strings.Contains(out, want) {
			t.Errorf("в выводе нет %q:\n%s", want, out)
		}
	}
}
