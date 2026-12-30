// Copyright (C) 2026 EloqData Inc.
// SPDX-License-Identifier: Apache-2.0

package engine

import (
	"encoding/binary"
	"encoding/json"
	"errors"
	"testing"

	pb "go.etcd.io/raft/v3/raftpb"
	"google.golang.org/protobuf/proto"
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

func proposalData(size int) []byte {
	data := make([]byte, 24+size)
	copy(data, "LPR1")
	binary.LittleEndian.PutUint32(data[20:], uint32(size))
	return data
}

func entryFrame(kind pb.EntryType, data []byte) *pb.Message {
	m := appendFrame(3, 7, 2, [2]uint64{8, 3})
	m.Entries[0].Type, m.Entries[0].Data = kind.Enum(), data
	return m
}

func memberJSON(t *testing.T, member Member) []byte {
	data, err := json.Marshal(member)
	if err != nil {
		t.Fatal(err)
	}
	return data
}

func confChange(t *testing.T, kind pb.ConfChangeType, id uint64, context []byte) []byte {
	data, err := proto.Marshal(&pb.ConfChange{Type: kind.Enum(), NodeId: new(id), Context: context})
	if err != nil {
		t.Fatal(err)
	}
	return data
}

func snapshotFrame(t *testing.T, change func(*pb.Snapshot)) *pb.Message {
	data, err := encodeSnapshot(testMembers(), []byte("state"))
	if err != nil {
		t.Fatal(err)
	}
	m := frame(pb.MsgSnap, 3)
	m.Snapshot = &pb.Snapshot{Data: data, Metadata: &pb.SnapshotMetadata{Index: new(uint64(9)), Term: new(uint64(3)), ConfState: &pb.ConfState{Voters: []uint64{1, 2, 3}}}}
	change(m.Snapshot)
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
		{"vote", frame(pb.MsgVote, 3), true},
		{"vote without term", frame(pb.MsgVote, 0), false},
		{"pre-vote without term", frame(pb.MsgPreVote, 0), false},
		{"heartbeat without term", frame(pb.MsgHeartbeat, 0), false},
		{"proposal", frame(pb.MsgProp, 3), false},
		{"read request", frame(pb.MsgReadIndex, 3), false},
		{"transfer request", frame(pb.MsgTransferLeader, 3), false},
		{"proposal entry", entryFrame(pb.EntryNormal, proposalData(1)), true},
		{"corrupt proposal entry", entryFrame(pb.EntryNormal, []byte("junk")), false},
		{"member entry", entryFrame(pb.EntryConfChange, confChange(t, pb.ConfChangeAddNode, 3, memberJSON(t, testMembers()[2]))), true},
		{"member entry for another ID", entryFrame(pb.EntryConfChange, confChange(t, pb.ConfChangeAddNode, 2, memberJSON(t, testMembers()[2]))), false},
		{"member entry without descriptor", entryFrame(pb.EntryConfChange, confChange(t, pb.ConfChangeAddNode, 3, nil)), false},
		{"member removal", entryFrame(pb.EntryConfChange, confChange(t, pb.ConfChangeRemoveNode, 3, nil)), true},
		{"member update", entryFrame(pb.EntryConfChange, confChange(t, pb.ConfChangeUpdateNode, 3, memberJSON(t, testMembers()[2]))), false},
		{"unknown member change", entryFrame(pb.EntryConfChange, confChange(t, pb.ConfChangeType(99), 3, memberJSON(t, testMembers()[2]))), false},
		{"corrupt member entry", entryFrame(pb.EntryConfChange, []byte("\xff")), false},
		{"joint entry", entryFrame(pb.EntryConfChangeV2, []byte("\x08\x02\x12\x04\x08\x01\x10\x03")), false},
		{"leave joint entry", entryFrame(pb.EntryConfChangeV2, nil), false},
		{"snapshot", snapshotFrame(t, func(*pb.Snapshot) {}), true},
		{"snapshot without metadata", snapshotFrame(t, func(s *pb.Snapshot) { s.Metadata = nil }), false},
		{"snapshot term above leader term", snapshotFrame(t, func(s *pb.Snapshot) { s.Metadata.Term = new(uint64(4)) }), false},
		{"snapshot envelope", snapshotFrame(t, func(s *pb.Snapshot) { s.Data = []byte("LMS1junkjunk") }), false},
		{"snapshot member missing", snapshotFrame(t, func(s *pb.Snapshot) { s.Metadata.ConfState.Voters = []uint64{1, 2} }), false},
		{"snapshot member twice", snapshotFrame(t, func(s *pb.Snapshot) { s.Metadata.ConfState.Learners = []uint64{1} }), false},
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
