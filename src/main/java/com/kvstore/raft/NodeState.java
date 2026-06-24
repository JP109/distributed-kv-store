package com.kvstore.raft;

public enum NodeState {
    FOLLOWER,
    CANDIDATE,
    LEADER
}
