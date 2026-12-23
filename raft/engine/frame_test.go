// Copyright (C) 2026 EloqData Inc.
// SPDX-License-Identifier: Apache-2.0

package engine

import (
	"errors"
	"testing"

	pb "go.etcd.io/raft/v3/raftpb"
)

func frame(kind pb.MessageType, term uint64) *pb.Message {
	return &pb.Message{Type: kind.Enum(), From: new(uint64(1)), To: new(uint64(2)), Term: new(term)}
}

func appendFrame(term, prevIndex, prevTerm uint64, entries ...[2]uint64) *pb.Message {
	m := frame(pb.MsgApp, term)
	m.Index, m.LogTerm = new(prevIndex), new(prevTerm)
	for _, e := range entries {
		m.Entries = append(m.Entries, &pb.Entry{Index: new(e[0]), Term: new(e[1])})
	}
	return m
}

func TestStepRefusesInconsistentFrames(t *testing.T) {
	for _, tc := range []struct {
		name  string
		m     *pb.Message
		valid bool
	}{
		{"heartbeat", frame(pb.MsgHeartbeat, 5), true},
		{"largest term", frame(pb.MsgVote, maxRemoteTerm), true},
		{"term out of range", frame(pb.MsgVote, maxRemoteTerm+1), false},
		{"empty append", appendFrame(3, 7, 2), true},
		{"append", appendFrame(3, 7, 2, [2]uint64{8, 2}, [2]uint64{9, 3}), true},
		{"index gap", appendFrame(3, 7, 2, [2]uint64{9, 3}), false},
		{"entry term regresses", appendFrame(3, 7, 2, [2]uint64{8, 3}, [2]uint64{9, 2}), false},
		{"entry term above leader term", appendFrame(3, 7, 2, [2]uint64{8, 4}), false},
		{"index overflow", appendFrame(3, ^uint64(0), 2, [2]uint64{0, 3}), false},
	} {
		t.Run(tc.name, func(t *testing.T) {
			r := &Runtime{cfg: Config{Local: testMembers()[1]}, stop: make(chan struct{}), control: make(chan *pb.Message, 1), ingress: make(chan *pb.Message, 1)}
			err := r.Step(tc.m)
			if tc.valid && err != nil || !tc.valid && !errors.Is(err, errInvalidFrame) {
				t.Fatalf("Step returned %v", err)
			}
			if queued := len(r.control) + len(r.ingress); queued == 1 != tc.valid {
				t.Fatalf("queued %d messages", queued)
			}
		})
	}
}

func TestStepIgnoresClaimsBeyondLog(t *testing.T) {
	// The log of testCore ends at index 1.
	r := &Runtime{cfg: Config{Local: testMembers()[1], QueueCapacity: 8, MaxPendingBytes: 2 << 20}, core: testCore(t, 2), liveness: map[uint64]*peerLiveness{}}
	for _, term := range []uint64{1, 4} {
		m := frame(pb.MsgHeartbeat, term)
		m.Commit = new(uint64(2))
		if err := r.step(m); err != nil {
			t.Fatal(err)
		}
		if s := r.core.status(); s.Term != 1 || s.Leader != 0 || s.Commit != 1 {
			t.Fatalf("a commit beyond the log changed the state: %+v", s)
		}
	}
	if r.beyondLog != 2 {
		t.Fatalf("counted %d ignored messages", r.beyondLog)
	}
	m := frame(pb.MsgHeartbeat, 1)
	m.Commit = new(uint64(1))
	if err := r.step(m); err != nil {
		t.Fatal(err)
	}
	if r.core.status().Leader != 1 {
		t.Fatal("a valid heartbeat was refused")
	}

	reply := frame(pb.MsgAppResp, 1)
	reply.Index = new(uint64(2))
	if !r.core.beyondLog(reply) {
		t.Fatal("accepted an acknowledgement of an entry that was never sent")
	}
	reply.Index = new(uint64(1))
	if r.core.beyondLog(reply) {
		t.Fatal("refused an acknowledgement within the log")
	}
}
