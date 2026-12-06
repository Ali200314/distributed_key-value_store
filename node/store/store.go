package store

import (
	"encoding/json"
	"errors"
	"time"

	"github.com/hashicorp/raft"
)

var _raftTimeout = 5 * time.Minute

type consistency = string

const (
	_set    = "set"
	_delete = "delete"

	ConsistencyStrong   consistency = "strong"
	ConsistencyEventual consistency = "eventual"
)

type Store interface {
	Create(string, string) error
	Read(string, consistency) (string, error)
	Delete(string) error
	Update(string, string) error
	NodeAddresses() []string
	LeaderAddress() string
	AddVoter(id, addr string) error
}

type store struct {
	raft *raft.Raft
	fsm  *Fsm
}

func New(f *Fsm, raft *raft.Raft) Store {
	return &store{
		fsm:  f,
		raft: raft,
	}
}

func (s *store) Create(key string, val string) error {
	if s.raft.State() != raft.Leader {
		return errors.New("follower unable to create")
	}
	cmd := command{
		Operation: _set,
		Key:       key,
		Value:     val,
	}
	cmdMarshaled, err := json.Marshal(cmd)
	if err != nil {
		return errors.New("unable to marshal command")
	}
	return s.raft.Apply(cmdMarshaled, _raftTimeout).Error()
}

func (s *store) Read(key string, cons consistency) (string, error) {
	if cons == ConsistencyStrong {
		if s.raft.State() != raft.Leader {
			return "", errors.New("strong consistency not possible for follower")
		}
		if err := s.raft.VerifyLeader().Error(); err != nil {
			return "", err
		}
		targetIdx := s.raft.LastIndex()
		deadline := time.Now().Add(2 * time.Second)
		for s.raft.AppliedIndex() < targetIdx {
			if time.Now().After(deadline) {
				return "", errors.New("timed out waiting for FSM apply")
			}
			time.Sleep(time.Millisecond)
		}
	}

	return s.fsm.Read(key), nil
}

func (s *store) Delete(key string) error {
	if s.raft.State() != raft.Leader {
		return errors.New("follower unable to delete")
	}
	cmd := command{
		Operation: _delete,
		Key:       key,
	}
	cmdMarshaled, err := json.Marshal(cmd)
	if err != nil {
		return errors.New("unable to marshal command")
	}
	return s.raft.Apply(cmdMarshaled, _raftTimeout).Error()
}

func (s *store) Update(key string, val string) error {
	if s.raft.State() != raft.Leader {
		return errors.New("follower unable to update")
	}
	cmd := command{
		Operation: _set,
		Key:       key,
		Value:     val,
	}
	cmdMarshaled, err := json.Marshal(cmd)
	if err != nil {
		return errors.New("unable to marshal command")
	}
	return s.raft.Apply(cmdMarshaled, _raftTimeout).Error()
}

func (s *store) NodeAddresses() []string {
	var addresses []string
	cfg := s.raft.GetConfiguration()
	for _, serv := range cfg.Configuration().Servers {
		addr := []byte(string(serv.Address))
		addr[12] = '7'
		addresses = append(addresses, string(addr))
	}
	return addresses
}
func (s *store) LeaderAddress() string {
	addr, _ := s.raft.LeaderWithID()
	addrStr := []byte(string(addr))
	addrStr[12] = '7'
	return string(addrStr)
}

func (s *store) AddVoter(id, addr string) error {
	f := s.raft.AddVoter(raft.ServerID(id), raft.ServerAddress(addr), 0, 0)
	return f.Error()
}
