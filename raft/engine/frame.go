// Copyright (C) 2026 EloqData Inc.
// SPDX-License-Identifier: Apache-2.0

package engine

import (
	"errors"
	"math"

	pb "go.etcd.io/raft/v3/raftpb"
	"google.golang.org/protobuf/proto"
)

// maxRemoteTerm leaves every member room for more elections than it can ever
// hold below the signed 64-bit term that Meta publishes to its other parts.
const maxRemoteTerm = uint64(1) << 62

var errInvalidFrame = errors.New("invalid remote Raft frame")

// validateFrame checks what a message must satisfy whatever the local log
// holds. RawNode takes these as invariants of a correct peer: it persists any
// higher term and panics on, or stores, entries that do not form a log.
func validateFrame(m *pb.Message) error {
	switch m.GetType() {
	case pb.MsgApp, pb.MsgAppResp, pb.MsgSnap, pb.MsgHeartbeat, pb.MsgHeartbeatResp,
		pb.MsgVote, pb.MsgVoteResp, pb.MsgPreVote, pb.MsgPreVoteResp, pb.MsgTimeoutNow:
	default:
		// Members neither forward proposals nor use the Raft read or transfer
		// requests. RawNode panics on several of these when they come from a peer.
		return errInvalidFrame
	}
	// RawNode takes a message without a term for a local one and skips its
	// term checks.
	if m.GetTerm() == 0 || m.GetTerm() > maxRemoteTerm || m.GetLogTerm() > maxRemoteTerm {
		return errInvalidFrame
	}
	if m.GetType() == pb.MsgSnap && !validSnapshot(m) {
		return errInvalidFrame
	}
	if m.GetType() != pb.MsgApp {
		if len(m.Entries) != 0 {
			return errInvalidFrame
		}
		return nil
	}
	index, term := m.GetIndex(), m.GetLogTerm()
	if index > math.MaxInt64 {
		return errInvalidFrame
	}
	for _, e := range m.Entries {
		if e.GetIndex() != index+1 || e.GetTerm() < term || !validEntry(e) {
			return errInvalidFrame
		}
		index, term = e.GetIndex(), e.GetTerm()
	}
	if term > m.GetTerm() {
		return errInvalidFrame
	}
	return nil
}

// validSnapshot checks what installing the image would otherwise find out only
// after RawNode has replaced its log with it.
func validSnapshot(m *pb.Message) bool {
	meta := m.GetSnapshot().GetMetadata()
	if meta.GetIndex() == 0 || meta.GetIndex() > math.MaxInt64 || meta.GetTerm() == 0 || meta.GetTerm() > m.GetTerm() {
		return false
	}
	members, _, err := decodeSnapshot(m.Snapshot.Data)
	if err != nil || validateSnapshotConfig(meta.ConfState, members) != nil {
		return false
	}
	// Lavik never enters a joint configuration, so every member has one role.
	conf := meta.ConfState
	return len(conf.VotersOutgoing) == 0 && len(conf.LearnersNext) == 0 && !conf.GetAutoLeave() &&
		len(conf.Voters)+len(conf.Learners) == len(members)
}

// validEntry checks the envelope of an entry. Whether the application can
// apply its content is known only after it is committed.
func validEntry(e *pb.Entry) bool {
	switch e.GetType() {
	case pb.EntryNormal:
		if len(e.Data) == 0 {
			return true
		}
		_, _, err := decodeProposal(e.Data)
		return err == nil
	case pb.EntryConfChange:
		var cc pb.ConfChange
		return proto.Unmarshal(e.Data, &cc) == nil && validMemberChange(cc.GetNodeId(), cc.GetType(), cc.Context)
	case pb.EntryConfChangeV2:
		var cc pb.ConfChangeV2
		if proto.Unmarshal(e.Data, &cc) != nil || len(cc.Changes) != 1 || cc.GetTransition() != pb.ConfChangeTransitionAuto {
			return false
		}
		return validMemberChange(cc.Changes[0].GetNodeId(), cc.Changes[0].GetType(), cc.Context)
	}
	return false
}

// validMemberChange requires the descriptor that a leader proposes with every
// member it adds or promotes.
func validMemberChange(id uint64, kind pb.ConfChangeType, descriptor []byte) bool {
	switch kind {
	case pb.ConfChangeRemoveNode:
		return id != 0
	case pb.ConfChangeAddNode, pb.ConfChangeAddLearnerNode:
		_, err := decodeMember(id, descriptor)
		return err == nil
	default:
		return false
	}
}

// beyondLog reports a message that claims more replicated entries than this
// member has. A leader sends a heartbeat commit only up to what this member
// acknowledged, and a follower acknowledges only what this leader sent.
// RawNode would panic on the first and lose its progress state on the second.
func (c *core) beyondLog(m *pb.Message) bool {
	switch m.GetType() {
	case pb.MsgHeartbeat:
		return m.GetCommit() > c.logicalLast
	case pb.MsgAppResp:
		return !m.GetReject() && m.GetIndex() > c.logicalLast
	}
	return false
}
