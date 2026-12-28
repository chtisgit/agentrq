// Copyright 2026 Contextual, Inc. https://agentrq.com
// This notice may not be modified or removed.
// SPDX-License-Identifier: AGPL-3.0-only OR LicenseRef-AgentRQ-Commercial

package ratelimit

import (
	"fmt"
	"sync"
	"time"
)

type Limiter interface {
	AllowWorkspace(userID int64) bool
	AllowTask(userID int64) bool
	AllowMessage(userID int64) bool
	AllowTelemetry(userID int64) bool
	AllowSkillImport(userID int64) bool
}

// Limit is how many of one action an account may take; 0 is no cap.
type Limit struct {
	PerSecond int `yaml:"perSecond"`
	PerMinute int `yaml:"perMinute"`
}

// Limits holds the Limit of each action, as base.yaml's ratelimit block does.
type Limits struct {
	Workspaces   Limit `yaml:"workspaces"`
	Tasks        Limit `yaml:"tasks"`
	Messages     Limit `yaml:"messages"`
	Telemetry    Limit `yaml:"telemetry"`
	SkillImports Limit `yaml:"skillImports"`
}

// Check refuses a negative limit.
func (l Limits) Check() error {
	for _, a := range []struct {
		name string
		Limit
	}{
		{"workspaces", l.Workspaces}, {"tasks", l.Tasks}, {"messages", l.Messages},
		{"telemetry", l.Telemetry}, {"skillImports", l.SkillImports},
	} {
		if a.PerSecond < 0 {
			return fmt.Errorf("ratelimit.%s.perSecond: %d is negative", a.name, a.PerSecond)
		}
		if a.PerMinute < 0 {
			return fmt.Errorf("ratelimit.%s.perMinute: %d is negative", a.name, a.PerMinute)
		}
	}
	return nil
}

type rotatingBucket struct {
	LastUpdate int64
	Buckets    [60]uint32
}

type limiter struct {
	sync.Mutex
	limits            Limits
	workspaceRequests map[int64]*rotatingBucket
	taskRequests      map[int64]*rotatingBucket
	messageRequests   map[int64]*rotatingBucket
	telemetryRequests map[int64]*rotatingBucket
	importRequests    map[int64]*rotatingBucket
}

func New(limits Limits) Limiter {
	return &limiter{
		limits:            limits,
		workspaceRequests: make(map[int64]*rotatingBucket),
		taskRequests:      make(map[int64]*rotatingBucket),
		messageRequests:   make(map[int64]*rotatingBucket),
		telemetryRequests: make(map[int64]*rotatingBucket),
		importRequests:    make(map[int64]*rotatingBucket),
	}
}

func (l *limiter) AllowWorkspace(userID int64) bool {
	l.Lock()
	defer l.Unlock()

	now := time.Now().Unix()
	rb, ok := l.workspaceRequests[userID]
	if !ok {
		rb = &rotatingBucket{}
		l.workspaceRequests[userID] = rb
	}

	return allow(rb, now, l.limits.Workspaces)
}

func (l *limiter) AllowTask(userID int64) bool {
	l.Lock()
	defer l.Unlock()

	now := time.Now().Unix()
	rb, ok := l.taskRequests[userID]
	if !ok {
		rb = &rotatingBucket{}
		l.taskRequests[userID] = rb
	}

	return allow(rb, now, l.limits.Tasks)
}

func (l *limiter) AllowMessage(userID int64) bool {
	l.Lock()
	defer l.Unlock()

	now := time.Now().Unix()
	rb, ok := l.messageRequests[userID]
	if !ok {
		rb = &rotatingBucket{}
		l.messageRequests[userID] = rb
	}

	return allow(rb, now, l.limits.Messages)
}

// AllowTelemetry caps client-reported telemetry, by default at 60 per rolling
// minute.
//
// Unlike the other buckets this guards a route whose whole job is to be called
// from the browser on a click, so the ceiling is what stops a page — buggy or
// hostile — from inflating the counters it feeds.
//
// It was 2/second and 10/minute when the only client-reported actions were two
// rare local-AI events. Interface usage is a different traffic profile
// altogether: shortcuts, searches and copies are ordinary interactions, and an
// engaged user passes ten a minute without trying. Left at ten, the new counts
// would be silently short *and* would starve the local-AI metrics that share
// this bucket — a change that quietly degrades a metric which works today.
//
// Sixty a minute is one a second sustained, which no honest interface exceeds
// and which still bounds a hostile page to sixty small rows per user per
// minute. The per-second burst of five covers a genuine flurry — a shortcut
// that switches view and is counted as both — without letting a loop run away.
func (l *limiter) AllowTelemetry(userID int64) bool {
	l.Lock()
	defer l.Unlock()

	now := time.Now().Unix()
	rb, ok := l.telemetryRequests[userID]
	if !ok {
		rb = &rotatingBucket{}
		l.telemetryRequests[userID] = rb
	}

	return allow(rb, now, l.limits.Telemetry)
}

// AllowSkillImport caps GitHub skill imports, by default at one a second and
// five a minute. Each downloads a whole repository and spends two of the server's
// sixty unauthenticated GitHub API calls an hour, which every user shares.
func (l *limiter) AllowSkillImport(userID int64) bool {
	l.Lock()
	defer l.Unlock()

	now := time.Now().Unix()
	rb, ok := l.importRequests[userID]
	if !ok {
		rb = &rotatingBucket{}
		l.importRequests[userID] = rb
	}

	return allow(rb, now, l.limits.SkillImports)
}

func allow(rb *rotatingBucket, now int64, limit Limit) bool {
	// Calculate difference and clear stale buckets
	diff := now - rb.LastUpdate
	if diff >= 60 {
		rb.Buckets = [60]uint32{}
	} else if diff > 0 {
		for t := rb.LastUpdate + 1; t <= now; t++ {
			rb.Buckets[t%60] = 0
		}
	}

	// Enforce second-level limit
	if limit.PerSecond > 0 && int(rb.Buckets[now%60]) >= limit.PerSecond {
		return false
	}

	// Enforce minute-level limit
	var sum int
	for _, count := range rb.Buckets {
		sum += int(count)
	}
	if limit.PerMinute > 0 && sum >= limit.PerMinute {
		return false
	}

	// Record request
	rb.Buckets[now%60]++
	rb.LastUpdate = now
	return true
}
