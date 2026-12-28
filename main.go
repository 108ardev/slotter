package main

import (
	"bufio"
	"context"
	"database/sql"
	"errors"
	"fmt"
	"io"
	"os"
	"strconv"
	"strings"
	"sync"
	"time"

	_ "github.com/jackc/pgx/v5/stdlib"

	"slotter/internal/schedule"
)

const dbTimeout = 5 * time.Second

var messages = map[error]string{
	schedule.ErrBadTime:  "Неверное время: %s",
	schedule.ErrExists:   "Слот %s уже есть",
	schedule.ErrNotFound: "Слота %s нет",
	schedule.ErrNoClient: "На %s никто не записан",
	schedule.ErrTaken:    "Слот %s уже занят",
}

func report(out io.Writer, err error) {
	var te *schedule.TimeError
	if errors.As(err, &te) {
		if format, ok := messages[te.Err]; ok {
			fmt.Fprintf(out, format+"\n", te.Time)
			return
		}
	}
	fmt.Fprintln(out, "Ошибка:", err)
}

func openDB(ctx context.Context) (*sql.DB, error) {
	dsn := os.Getenv("SLOTTER_DSN")
	if dsn == "" {
		dsn = "postgres://postgres:slotter@localhost:5432/slotter?sslmode=disable"
	}
	db, err := sql.Open("pgx", dsn)
	if err != nil {
		return nil, err
	}
	ctx, cancel := context.WithTimeout(ctx, dbTimeout)
	defer cancel()
	if err := db.PingContext(ctx); err != nil {
		db.Close()
		return nil, err
	}
	if err := schedule.Migrate(ctx, db); err != nil {
		db.Close()
		return nil, fmt.Errorf("создание таблицы расписания: %w", err)
	}
	return db, nil
}

func main() {
	ctx, stop := context.WithCancel(context.Background())
	db, err := openDB(ctx)
	if err != nil {
		stop()
		fmt.Fprintln(os.Stderr, "Не смог открыть базу:", err)
		os.Exit(1)
	}
	s := schedule.New(schedule.PGStorage{DB: db})
	var wg sync.WaitGroup
	wg.Go(func() { remind(ctx, s) })

	err = run(ctx, s, os.Stdin, os.Stdout)
	stop()
	wg.Wait()
	db.Close()
	if err != nil {
		fmt.Fprintln(os.Stderr, "Ошибка ввода:", err)
		os.Exit(1)
	}
}

var argCount = map[string]int{
	"add": 1, "fill": 3, "book": 2, "cancel": 1, "move": 2,
	"list": 0, "free": 0, "next": 1, "exit": 0,
}

func run(ctx context.Context, s *schedule.Schedule, in io.Reader, out io.Writer) error {
	scanner := bufio.NewScanner(in)
	fmt.Fprintln(out, "Как тебя зовут?")
	if !scanner.Scan() {
		return scanner.Err()
	}
	name := strings.TrimSpace(scanner.Text())
	fmt.Fprintln(out, "Привет, "+name+"! Я Slotter, веду твое расписание")
	fmt.Fprintln(out, "Команды: add, fill, book, cancel, move, list, free, next, exit")
	fmt.Fprintln(out, "fill 09:00 10:00 15 — каждые 15 минут с 09:00 до 10:00, не включая 10:00")

	for scanner.Scan() {
		fields := strings.Fields(scanner.Text())
		if len(fields) == 0 {
			continue
		}
		cmd, args := fields[0], fields[1:]
		n, ok := argCount[cmd]
		if !ok {
			fmt.Fprintln(out, "Нет такой команды:", cmd)
			continue
		}
		if len(args) != n {
			fmt.Fprintf(out, "Команда %s ожидает аргументов: %d\n", cmd, n)
			continue
		}
		if cmd == "exit" {
			fmt.Fprintln(out, "До встречи, "+name)
			return nil
		}
		if err := execute(ctx, s, out, cmd, args); err != nil {
			report(out, err)
		}
	}
	return scanner.Err()
}

func execute(ctx context.Context, s *schedule.Schedule, out io.Writer, cmd string, args []string) error {
	ctx, cancel := context.WithTimeout(ctx, dbTimeout)
	defer cancel()
	switch cmd {
	case "add":
		if err := s.Add(ctx, args[0]); err != nil {
			return err
		}
		fmt.Fprintln(out, "Слот "+args[0]+" добавлен")
	case "fill":
		step, err := strconv.Atoi(args[2])
		if err != nil {
			return schedule.ErrBadStep
		}
		n, err := s.Fill(ctx, args[0], args[1], step)
		if err != nil {
			return err
		}
		fmt.Fprintln(out, "Добавлено слотов:", n)
	case "book":
		if err := s.Book(ctx, args[0], args[1]); err != nil {
			return err
		}
		fmt.Fprintf(out, "Записал на %s: %s\n", args[0], args[1])
	case "cancel":
		client, err := s.Cancel(ctx, args[0])
		if err != nil {
			return err
		}
		fmt.Fprintf(out, "Отменил запись на %s: %s\n", args[0], client)
	case "move":
		client, err := s.Move(ctx, args[0], args[1])
		if err != nil {
			return err
		}
		fmt.Fprintf(out, "Перенес на %s: %s (было %s)\n", args[1], client, args[0])
	case "list":
		slots, err := s.List(ctx)
		if err != nil {
			return err
		}
		if len(slots) == 0 {
			fmt.Fprintln(out, "Слотов пока нет")
		}
		for _, sl := range slots {
			if sl.IsFree() {
				fmt.Fprintln(out, sl.Time, "свободно")
			} else {
				fmt.Fprintln(out, sl.Time, sl.Client)
			}
		}
	case "free":
		free, total, err := s.Free(ctx)
		if err != nil {
			return err
		}
		if total == 0 {
			fmt.Fprintln(out, "Слотов пока нет")
		} else {
			fmt.Fprintf(out, "Свободно: %d из %d\n", free, total)
		}
	case "next":
		slot, err := s.Next(ctx, args[0])
		if errors.Is(err, schedule.ErrNotFound) {
			fmt.Fprintln(out, "После "+args[0]+" свободных слотов нет")
			return nil
		}
		if err != nil {
			return err
		}
		fmt.Fprintln(out, "Ближайший свободный:", slot)
	}
	return nil
}

func remind(ctx context.Context, s *schedule.Schedule) {
	var sent map[schedule.Slot]bool
	ticker := time.NewTicker(10 * time.Second)
	defer ticker.Stop()
	for {
		select {
		case <-ctx.Done():
			return
		case now := <-ticker.C:
			queryCtx, cancel := context.WithTimeout(ctx, dbTimeout)
			slots, err := s.Upcoming(queryCtx, now.Hour()*60+now.Minute(), 30)
			cancel()
			if ctx.Err() != nil {
				return
			}
			if err != nil {
				fmt.Fprintln(os.Stderr, "Ошибка напоминаний:", err)
				continue
			}
			current := make(map[schedule.Slot]bool, len(slots))
			for _, sl := range slots {
				if !sent[sl] {
					fmt.Println("Напоминание: в " + sl.Time + " придет " + sl.Client)
				}
				current[sl] = true
			}
			sent = current
		}
	}
}
