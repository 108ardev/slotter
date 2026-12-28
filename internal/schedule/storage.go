package schedule

import (
	"context"
	"slices"
	"strings"
	"sync"
)

// Storage хранит проверенные расписанием времена в формате ЧЧ:ММ.
// Операции атомарны и безопасны для одновременного вызова.
type Storage interface {
	// List возвращает независимый снимок в порядке возрастания времени.
	List(ctx context.Context) ([]Slot, error)
	Add(ctx context.Context, t string) error
	// Fill пропускает существующие слоты и возвращает число новых.
	Fill(ctx context.Context, times []string) (int, error)
	// Book отклоняет пустое имя, поскольку им обозначается свободный слот.
	Book(ctx context.Context, t, client string) error
	Cancel(ctx context.Context, t string) (string, error)
	Move(ctx context.Context, from, to string) (string, error)
}

func addSlot(ctx context.Context, store Storage, t string) error {
	n, err := store.Fill(ctx, []string{t})
	if err != nil {
		return err
	}
	if n == 0 {
		return &TimeError{Time: t, Err: ErrExists}
	}
	return nil
}

func checkTimes(times []string) error {
	for _, t := range times {
		if _, err := minutes(t); err != nil {
			return err
		}
	}
	return nil
}

func checkClient(client string) error {
	if strings.TrimSpace(client) == "" {
		return ErrBadClient
	}
	return nil
}

// В обоих хранилищах проверяем занятость под блокировкой слотов.
type bookings map[string]string

func (b bookings) requireFree(t string) error {
	client, found := b[t]
	if !found {
		return &TimeError{Time: t, Err: ErrNotFound}
	}
	if client != "" {
		return &TimeError{Time: t, Err: ErrTaken}
	}
	return nil
}

func (b bookings) bookedClient(t string) (string, error) {
	client, found := b[t]
	if !found {
		return "", &TimeError{Time: t, Err: ErrNotFound}
	}
	if client == "" {
		return "", &TimeError{Time: t, Err: ErrNoClient}
	}
	return client, nil
}

// MemoryStorage хранит расписание в памяти. Нулевое значение готово к работе.
type MemoryStorage struct {
	mu    sync.Mutex
	slots bookings
}

// List возвращает отсортированную копию расписания.
func (m *MemoryStorage) List(ctx context.Context) ([]Slot, error) {
	m.mu.Lock()
	defer m.mu.Unlock()
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	slots := make([]Slot, 0, len(m.slots))
	for t, client := range m.slots {
		slots = append(slots, Slot{Time: t, Client: client})
	}
	slices.SortFunc(slots, func(a, b Slot) int { return strings.Compare(a.Time, b.Time) })
	return slots, nil
}

// Add добавляет слот или возвращает ErrExists.
func (m *MemoryStorage) Add(ctx context.Context, t string) error {
	return addSlot(ctx, m, t)
}

// Fill добавляет недостающие слоты под одной блокировкой.
func (m *MemoryStorage) Fill(ctx context.Context, times []string) (int, error) {
	if err := checkTimes(times); err != nil {
		return 0, err
	}
	m.mu.Lock()
	defer m.mu.Unlock()
	if err := ctx.Err(); err != nil {
		return 0, err
	}
	if m.slots == nil {
		m.slots = make(bookings)
	}
	before := len(m.slots)
	for _, t := range times {
		if _, found := m.slots[t]; !found {
			m.slots[t] = ""
		}
	}
	return len(m.slots) - before, nil
}

// Book записывает клиента, только если слот свободен.
func (m *MemoryStorage) Book(ctx context.Context, t, client string) error {
	if err := checkClient(client); err != nil {
		return err
	}
	m.mu.Lock()
	defer m.mu.Unlock()
	if err := ctx.Err(); err != nil {
		return err
	}
	if err := m.slots.requireFree(t); err != nil {
		return err
	}
	m.slots[t] = client
	return nil
}

// Cancel освобождает слот и возвращает имя клиента.
func (m *MemoryStorage) Cancel(ctx context.Context, t string) (string, error) {
	m.mu.Lock()
	defer m.mu.Unlock()
	if err := ctx.Err(); err != nil {
		return "", err
	}
	client, err := m.slots.bookedClient(t)
	if err != nil {
		return "", err
	}
	m.slots[t] = ""
	return client, nil
}

// Move переносит клиента между слотами под одной блокировкой.
func (m *MemoryStorage) Move(ctx context.Context, from, to string) (string, error) {
	m.mu.Lock()
	defer m.mu.Unlock()
	if err := ctx.Err(); err != nil {
		return "", err
	}
	client, err := m.slots.bookedClient(from)
	if err != nil {
		return "", err
	}
	if err := m.slots.requireFree(to); err != nil {
		return "", err
	}
	m.slots[from], m.slots[to] = "", client
	return client, nil
}
