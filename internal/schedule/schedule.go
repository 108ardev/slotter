// Package schedule управляет слотами и записями в расписании одного дня.
package schedule

import (
	"context"
	"errors"
	"fmt"
	"time"
)

// Ошибки расписания можно проверять с помощью errors.Is, в том числе внутри TimeError.
var (
	ErrBadTime   = errors.New("неверное время")
	ErrBadRange  = errors.New("начало интервала должно быть раньше конца")
	ErrBadStep   = errors.New("шаг должен быть целым положительным числом минут")
	ErrBadClient = errors.New("имя клиента не может быть пустым")
	ErrExists    = errors.New("слот уже есть")
	ErrNotFound  = errors.New("слота нет")
	ErrNoClient  = errors.New("никто не записан")
	ErrTaken     = errors.New("слот уже занят")
)

// TimeError указывает, к какому времени относится ошибка расписания.
type TimeError struct {
	Time string
	Err  error
}

// Error возвращает описание ошибки с указанием времени.
func (e *TimeError) Error() string {
	return e.Err.Error() + ": " + e.Time
}

// Unwrap возвращает исходную ошибку расписания.
func (e *TimeError) Unwrap() error {
	return e.Err
}

// Slot описывает время в формате ЧЧ:ММ и записанного клиента.
type Slot struct {
	Time   string `json:"time"`
	Client string `json:"client,omitempty"`
}

// IsFree сообщает, свободен ли слот.
func (sl Slot) IsFree() bool {
	return sl.Client == ""
}

// Schedule проверяет команды и выполняет их в хранилище.
type Schedule struct {
	store Storage
}

// New создаёт расписание с заданным хранилищем.
func New(store Storage) *Schedule {
	return &Schedule{store: store}
}

func minutes(t string) (int, error) {
	const layout = "15:04"
	parsed, err := time.Parse(layout, t)
	if err != nil || len(t) != len(layout) {
		return 0, &TimeError{Time: t, Err: ErrBadTime}
	}
	return parsed.Hour()*60 + parsed.Minute(), nil
}

// Add добавляет один свободный слот.
func (s *Schedule) Add(ctx context.Context, t string) error {
	if _, err := minutes(t); err != nil {
		return err
	}
	return s.store.Add(ctx, t)
}

// Fill добавляет недостающие слоты от from включительно до to исключительно.
// Шаг задан в минутах. Результат — число добавленных слотов.
func (s *Schedule) Fill(ctx context.Context, from, to string, step int) (int, error) {
	start, err := minutes(from)
	if err != nil {
		return 0, err
	}
	end, err := minutes(to)
	if err != nil {
		return 0, err
	}
	if start >= end {
		return 0, ErrBadRange
	}
	if step <= 0 {
		return 0, ErrBadStep
	}

	count := 1 + (end-start-1)/step
	times := make([]string, count)
	for i := range times {
		m := start + i*step
		times[i] = fmt.Sprintf("%02d:%02d", m/60, m%60)
	}
	return s.store.Fill(ctx, times)
}

// Book записывает клиента на свободное время.
func (s *Schedule) Book(ctx context.Context, t, client string) error {
	if _, err := minutes(t); err != nil {
		return err
	}
	return s.store.Book(ctx, t, client)
}

// Cancel отменяет запись и возвращает имя клиента.
func (s *Schedule) Cancel(ctx context.Context, t string) (string, error) {
	if _, err := minutes(t); err != nil {
		return "", err
	}
	return s.store.Cancel(ctx, t)
}

// Move переносит запись в свободный слот и возвращает имя клиента.
func (s *Schedule) Move(ctx context.Context, from, to string) (string, error) {
	if _, err := minutes(from); err != nil {
		return "", err
	}
	if _, err := minutes(to); err != nil {
		return "", err
	}
	return s.store.Move(ctx, from, to)
}

// List возвращает все слоты по возрастанию времени.
func (s *Schedule) List(ctx context.Context) ([]Slot, error) {
	return s.store.List(ctx)
}

// Free возвращает число свободных слотов и общее число слотов.
func (s *Schedule) Free(ctx context.Context) (int, int, error) {
	slots, err := s.store.List(ctx)
	if err != nil {
		return 0, 0, err
	}
	count := 0
	for _, sl := range slots {
		if sl.IsFree() {
			count++
		}
	}
	return count, len(slots), nil
}

// Next возвращает ближайшее свободное время начиная с t включительно.
func (s *Schedule) Next(ctx context.Context, t string) (string, error) {
	if _, err := minutes(t); err != nil {
		return "", err
	}
	slots, err := s.store.List(ctx)
	if err != nil {
		return "", err
	}
	for _, sl := range slots {
		if sl.Time >= t && sl.IsFree() {
			return sl.Time, nil
		}
	}
	return "", &TimeError{Time: t, Err: ErrNotFound}
}

// Upcoming возвращает записи за следующие within минут этого дня.
// now — число минут с полуночи.
func (s *Schedule) Upcoming(ctx context.Context, now, within int) ([]Slot, error) {
	slots, err := s.store.List(ctx)
	if err != nil {
		return nil, err
	}
	var out []Slot
	for _, sl := range slots {
		at, err := minutes(sl.Time)
		if err != nil {
			return nil, err
		}
		if left := at - now; !sl.IsFree() && left > 0 && left <= within {
			out = append(out, sl)
		}
	}
	return out, nil
}
