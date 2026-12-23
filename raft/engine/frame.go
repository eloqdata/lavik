// Copyright (C) 2026 EloqData Inc.
// SPDX-License-Identifier: Apache-2.0

package engine

import (
	"errors"
	"math"

	pb "go.etcd.io/raft/v3/raftpb"
)

// maxRemoteTerm leaves every member room for more elections than it can ever
// hold below the signed 64-bit term that Meta publishes to its other parts.
const maxRemoteTerm = uint64(1) << 62

var errInvalidFrame = errors.New("invalid remote Raft frame")

// validateFrame checks what a message must satisfy whatever the local log
// holds. RawNode takes these as invariants of a correct peer: it persists any
// higher term and panics on, or stores, entries that do not form a log.
func validateFrame(m *pb.Message) error {
	if m.GetTerm() > maxRemoteTerm || m.GetLogTerm() > maxRemoteTerm {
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
		if e.GetIndex() != index+1 || e.GetTerm() < term {
			return errInvalidFrame
		}
		index, term = e.GetIndex(), e.GetTerm()
	}
	if term > m.GetTerm() {
		return errInvalidFrame
	}
	return nil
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
