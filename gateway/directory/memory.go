package directory

import (
	"context"
	"sort"
	"strings"
	"sync"
	"time"

	"gateway/contracts"
	"gateway/store"
)

type bindingCode struct {
	link      contracts.IdentityLink
	expiresAt time.Time
	used      bool
}

type wsBindingCode struct {
	code contracts.WorkspaceBindingCode
	used bool
}

type Memory struct {
	mu              sync.RWMutex
	tenants         map[string]contracts.Tenant
	users           map[string]contracts.User
	members         map[string]contracts.Member
	agents          map[string]contracts.Agent
	identityLinks   map[string]contracts.IdentityLink
	bindingCodes    map[string]*bindingCode
	channelBindings map[string]contracts.ChannelBinding
	wsBindingCodes  map[string]*wsBindingCode
	channelWS       map[string]contracts.ChannelWorkspaceBinding
	sessionMembers  map[string]contracts.SessionMember
	apiKeys         map[string]contracts.UserAPIKey
	apiKeyHashes    map[string]string // hash -> key id
}

func NewMemory() *Memory {
	now := time.Now().UTC()
	m := &Memory{
		tenants:         map[string]contracts.Tenant{},
		users:           map[string]contracts.User{},
		members:         map[string]contracts.Member{},
		agents:          map[string]contracts.Agent{},
		identityLinks:   map[string]contracts.IdentityLink{},
		bindingCodes:    map[string]*bindingCode{},
		channelBindings: map[string]contracts.ChannelBinding{},
		wsBindingCodes:  map[string]*wsBindingCode{},
		channelWS:       map[string]contracts.ChannelWorkspaceBinding{},
		sessionMembers:  map[string]contracts.SessionMember{},
		apiKeys:         map[string]contracts.UserAPIKey{},
		apiKeyHashes:    map[string]string{},
	}
	m.tenants["tenant_dev"] = contracts.Tenant{ID: "tenant_dev", Name: "Dev Workspace", CreatedAt: now}
	m.tenants["tenant_t"] = contracts.Tenant{ID: "tenant_t", Name: "Test Workspace", CreatedAt: now}
	m.users["user_dev"] = contracts.User{ID: "user_dev", TenantID: "tenant_dev", Email: "dev@example.com", DisplayName: "Dev User", CreatedAt: now}
	m.users["user_t"] = contracts.User{ID: "user_t", TenantID: "tenant_t", Email: "test@example.com", DisplayName: "Test User", CreatedAt: now}
	m.members[memberKey("tenant_dev", "user_dev")] = contracts.Member{TenantID: "tenant_dev", UserID: "user_dev", Role: "owner", Email: "dev@example.com", DisplayName: "Dev User", CreatedAt: now}
	m.members[memberKey("tenant_t", "user_t")] = contracts.Member{TenantID: "tenant_t", UserID: "user_t", Role: "owner", Email: "test@example.com", DisplayName: "Test User", CreatedAt: now}
	m.agents["agent_dev"] = contracts.Agent{ID: "agent_dev", TenantID: "tenant_dev", Name: "Dev Agent", HarnessType: "claude-agent-sdk", Model: "deepseek-flash", CreatedAt: now, UpdatedAt: now}
	m.agents["agent_1"] = contracts.Agent{ID: "agent_1", TenantID: "tenant_t", Name: "Test Agent", HarnessType: "claude-agent-sdk", CreatedAt: now, UpdatedAt: now}
	return m
}

func memberKey(tenantID, userID string) string { return tenantID + "/" + userID }

func (m *Memory) GetUser(_ context.Context, userID string) (contracts.User, error) {
	m.mu.RLock()
	defer m.mu.RUnlock()
	u, ok := m.users[userID]
	if !ok {
		return u, store.ErrNotFound
	}
	return u, nil
}

func (m *Memory) GetTenant(_ context.Context, tenantID string) (contracts.Tenant, error) {
	m.mu.RLock()
	defer m.mu.RUnlock()
	t, ok := m.tenants[tenantID]
	if !ok {
		return t, store.ErrNotFound
	}
	return t, nil
}

func (m *Memory) ListTenantsForUser(_ context.Context, userID string) ([]contracts.Tenant, error) {
	m.mu.RLock()
	defer m.mu.RUnlock()
	var out []contracts.Tenant
	for _, mem := range m.members {
		if mem.UserID != userID {
			continue
		}
		if t, ok := m.tenants[mem.TenantID]; ok {
			out = append(out, t)
		}
	}
	sort.Slice(out, func(i, j int) bool { return out[i].Name < out[j].Name })
	return out, nil
}

func (m *Memory) ListMembers(_ context.Context, tenantID string) ([]contracts.Member, error) {
	m.mu.RLock()
	defer m.mu.RUnlock()
	var out []contracts.Member
	for _, mem := range m.members {
		if mem.TenantID == tenantID {
			out = append(out, mem)
		}
	}
	sort.Slice(out, func(i, j int) bool { return out[i].CreatedAt.Before(out[j].CreatedAt) })
	return out, nil
}

func (m *Memory) GetMembership(_ context.Context, tenantID, userID string) (string, error) {
	m.mu.RLock()
	defer m.mu.RUnlock()
	mem, ok := m.members[memberKey(tenantID, userID)]
	if !ok {
		return "", store.ErrNotFound
	}
	return mem.Role, nil
}

func (m *Memory) EnsureUser(_ context.Context, tenantID, email, displayName string) (contracts.User, error) {
	m.mu.Lock()
	defer m.mu.Unlock()
	for _, u := range m.users {
		if u.TenantID == tenantID && strings.EqualFold(u.Email, email) {
			return u, nil
		}
	}
	id := "usr_" + store.NewID()[:16]
	now := time.Now().UTC()
	u := contracts.User{ID: id, TenantID: tenantID, Email: email, DisplayName: displayName, CreatedAt: now}
	m.users[id] = u
	return u, nil
}

func (m *Memory) AddMember(_ context.Context, tenantID, userID, role string) error {
	m.mu.Lock()
	defer m.mu.Unlock()
	u, ok := m.users[userID]
	if !ok {
		return store.ErrNotFound
	}
	now := time.Now().UTC()
	m.members[memberKey(tenantID, userID)] = contracts.Member{
		TenantID: tenantID, UserID: userID, Role: role,
		Email: u.Email, DisplayName: u.DisplayName, CreatedAt: now,
	}
	return nil
}

func (m *Memory) UpdateMemberRole(_ context.Context, tenantID, userID, role string) error {
	m.mu.Lock()
	defer m.mu.Unlock()
	k := memberKey(tenantID, userID)
	mem, ok := m.members[k]
	if !ok {
		return store.ErrNotFound
	}
	mem.Role = role
	m.members[k] = mem
	return nil
}

func (m *Memory) RemoveMember(_ context.Context, tenantID, userID string) error {
	m.mu.Lock()
	defer m.mu.Unlock()
	k := memberKey(tenantID, userID)
	if _, ok := m.members[k]; !ok {
		return store.ErrNotFound
	}
	delete(m.members, k)
	return nil
}

func (m *Memory) ListAgents(_ context.Context, tenantID string) ([]contracts.Agent, error) {
	m.mu.RLock()
	defer m.mu.RUnlock()
	var out []contracts.Agent
	for _, a := range m.agents {
		if a.TenantID == tenantID {
			out = append(out, a)
		}
	}
	sort.Slice(out, func(i, j int) bool { return out[i].Name < out[j].Name })
	return out, nil
}

func identityKey(provider, externalUID string) string { return provider + "|" + externalUID }
func channelKey(provider, channelID, threadID string) string {
	return provider + "|" + channelID + "|" + threadID
}

func (m *Memory) GetIdentityLink(_ context.Context, provider, externalUID string) (contracts.IdentityLink, error) {
	m.mu.RLock()
	defer m.mu.RUnlock()
	l, ok := m.identityLinks[identityKey(provider, externalUID)]
	if !ok {
		return l, store.ErrNotFound
	}
	return l, nil
}

func (m *Memory) CreateIdentityLink(_ context.Context, link contracts.IdentityLink) error {
	m.mu.Lock()
	defer m.mu.Unlock()
	if link.CreatedAt.IsZero() {
		link.CreatedAt = time.Now().UTC()
	}
	m.identityLinks[identityKey(link.Provider, link.ExternalUID)] = link
	return nil
}

func (m *Memory) CreateBindingCode(_ context.Context, code, tenantID, userID, provider string, expiresAt time.Time) error {
	m.mu.Lock()
	defer m.mu.Unlock()
	if existing, ok := m.bindingCodes[code]; ok && !existing.used && existing.expiresAt.After(time.Now()) {
		return store.ErrConflict
	}
	m.bindingCodes[code] = &bindingCode{
		link:      contracts.IdentityLink{TenantID: tenantID, UserID: userID, Provider: provider, CreatedAt: time.Now().UTC()},
		expiresAt: expiresAt,
	}
	return nil
}

func (m *Memory) ConsumeBindingCode(_ context.Context, code, provider string) (contracts.IdentityLink, error) {
	m.mu.Lock()
	defer m.mu.Unlock()
	bc, ok := m.bindingCodes[code]
	if !ok || bc.used || bc.expiresAt.Before(time.Now()) || bc.link.Provider != provider {
		return contracts.IdentityLink{}, store.ErrNotFound
	}
	bc.used = true
	return bc.link, nil
}

func (m *Memory) GetChannelBinding(_ context.Context, provider, channelID, threadID string) (contracts.ChannelBinding, error) {
	m.mu.RLock()
	defer m.mu.RUnlock()
	b, ok := m.channelBindings[channelKey(provider, channelID, threadID)]
	if !ok {
		return b, store.ErrNotFound
	}
	return b, nil
}

func (m *Memory) CreateChannelBinding(_ context.Context, binding contracts.ChannelBinding) error {
	m.mu.Lock()
	defer m.mu.Unlock()
	k := channelKey(binding.Provider, binding.ChannelID, binding.ThreadID)
	if _, ok := m.channelBindings[k]; ok {
		return nil
	}
	if binding.CreatedAt.IsZero() {
		binding.CreatedAt = time.Now().UTC()
	}
	m.channelBindings[k] = binding
	return nil
}

func (m *Memory) SetChannelBinding(_ context.Context, binding contracts.ChannelBinding) error {
	m.mu.Lock()
	defer m.mu.Unlock()
	k := channelKey(binding.Provider, binding.ChannelID, binding.ThreadID)
	if binding.CreatedAt.IsZero() {
		binding.CreatedAt = time.Now().UTC()
	}
	if existing, ok := m.channelBindings[k]; ok {
		existing.SessionID = binding.SessionID
		existing.TenantID = binding.TenantID
		m.channelBindings[k] = existing
		return nil
	}
	m.channelBindings[k] = binding
	return nil
}

func (m *Memory) CreateWorkspaceBindingCode(_ context.Context, code, tenantID, workspaceID, userID, provider string, expiresAt time.Time) error {
	m.mu.Lock()
	defer m.mu.Unlock()
	m.wsBindingCodes[code] = &wsBindingCode{code: contracts.WorkspaceBindingCode{
		Code: code, TenantID: tenantID, WorkspaceID: workspaceID,
		UserID: userID, Provider: provider, ExpiresAt: expiresAt,
	}}
	return nil
}

func (m *Memory) ConsumeWorkspaceBindingCode(_ context.Context, code, provider string) (contracts.WorkspaceBindingCode, error) {
	m.mu.Lock()
	defer m.mu.Unlock()
	bc, ok := m.wsBindingCodes[code]
	if !ok || bc.used || bc.code.Provider != provider || bc.code.ExpiresAt.Before(time.Now()) {
		return contracts.WorkspaceBindingCode{}, store.ErrNotFound
	}
	bc.used = true
	now := time.Now().UTC()
	bc.code.UsedAt = &now
	return bc.code, nil
}

func (m *Memory) GetChannelWorkspaceBinding(_ context.Context, provider, channelID, threadID string) (contracts.ChannelWorkspaceBinding, error) {
	m.mu.RLock()
	defer m.mu.RUnlock()
	b, ok := m.channelWS[channelKey(provider, channelID, threadID)]
	if !ok {
		return b, store.ErrNotFound
	}
	return b, nil
}

func (m *Memory) SetChannelWorkspaceBinding(_ context.Context, binding contracts.ChannelWorkspaceBinding) error {
	m.mu.Lock()
	defer m.mu.Unlock()
	binding.UpdatedAt = time.Now().UTC()
	m.channelWS[channelKey(binding.Provider, binding.ChannelID, binding.ThreadID)] = binding
	return nil
}

func (m *Memory) DeleteChannelWorkspaceBinding(_ context.Context, provider, channelID, threadID string) error {
	m.mu.Lock()
	defer m.mu.Unlock()
	delete(m.channelWS, channelKey(provider, channelID, threadID))
	return nil
}

func sessionMemberKey(tenantID, sessionID, userID string) string {
	return tenantID + "|" + sessionID + "|" + userID
}

func (m *Memory) GetSessionMemberRole(_ context.Context, tenantID, sessionID, userID string) (string, error) {
	m.mu.RLock()
	defer m.mu.RUnlock()
	mem, ok := m.sessionMembers[sessionMemberKey(tenantID, sessionID, userID)]
	if !ok {
		return "", store.ErrNotFound
	}
	return mem.Role, nil
}

func (m *Memory) ListSessionMembers(_ context.Context, tenantID, sessionID string) ([]contracts.SessionMember, error) {
	m.mu.RLock()
	defer m.mu.RUnlock()
	var out []contracts.SessionMember
	for _, mem := range m.sessionMembers {
		if mem.TenantID == tenantID && mem.SessionID == sessionID {
			out = append(out, mem)
		}
	}
	sort.Slice(out, func(i, j int) bool {
		if out[i].Role == "owner" && out[j].Role != "owner" {
			return true
		}
		if out[j].Role == "owner" && out[i].Role != "owner" {
			return false
		}
		return out[i].CreatedAt.Before(out[j].CreatedAt)
	})
	return out, nil
}

func (m *Memory) UpsertSessionMember(_ context.Context, mem contracts.SessionMember) error {
	m.mu.Lock()
	defer m.mu.Unlock()
	if mem.CreatedAt.IsZero() {
		mem.CreatedAt = time.Now().UTC()
	}
	if u, ok := m.users[mem.UserID]; ok {
		mem.Email = u.Email
		mem.DisplayName = u.DisplayName
	}
	m.sessionMembers[sessionMemberKey(mem.TenantID, mem.SessionID, mem.UserID)] = mem
	return nil
}

func (m *Memory) RemoveSessionMember(_ context.Context, tenantID, sessionID, userID string) error {
	m.mu.Lock()
	defer m.mu.Unlock()
	k := sessionMemberKey(tenantID, sessionID, userID)
	if _, ok := m.sessionMembers[k]; !ok {
		return store.ErrNotFound
	}
	delete(m.sessionMembers, k)
	return nil
}

func (m *Memory) CreateUserAPIKey(_ context.Context, key contracts.UserAPIKey, keyHash string) error {
	m.mu.Lock()
	defer m.mu.Unlock()
	if key.CreatedAt.IsZero() {
		key.CreatedAt = time.Now().UTC()
	}
	if _, exists := m.apiKeyHashes[keyHash]; exists {
		return store.ErrConflict
	}
	m.apiKeys[key.ID] = key
	m.apiKeyHashes[keyHash] = key.ID
	return nil
}

func (m *Memory) ListUserAPIKeys(_ context.Context, tenantID, userID string) ([]contracts.UserAPIKey, error) {
	m.mu.RLock()
	defer m.mu.RUnlock()
	var out []contracts.UserAPIKey
	for _, k := range m.apiKeys {
		if k.TenantID == tenantID && k.UserID == userID && k.RevokedAt == nil {
			out = append(out, k)
		}
	}
	sort.Slice(out, func(i, j int) bool { return out[i].CreatedAt.After(out[j].CreatedAt) })
	return out, nil
}

func (m *Memory) RevokeUserAPIKey(_ context.Context, tenantID, userID, keyID string) error {
	m.mu.Lock()
	defer m.mu.Unlock()
	k, ok := m.apiKeys[keyID]
	if !ok || k.TenantID != tenantID || k.UserID != userID || k.RevokedAt != nil {
		return store.ErrNotFound
	}
	now := time.Now().UTC()
	k.RevokedAt = &now
	m.apiKeys[keyID] = k
	return nil
}

func (m *Memory) LookupUserAPIKey(_ context.Context, keyHash string) (contracts.UserAPIKey, error) {
	m.mu.RLock()
	defer m.mu.RUnlock()
	id, ok := m.apiKeyHashes[keyHash]
	if !ok {
		return contracts.UserAPIKey{}, store.ErrNotFound
	}
	k, ok := m.apiKeys[id]
	if !ok || k.RevokedAt != nil {
		return contracts.UserAPIKey{}, store.ErrNotFound
	}
	return k, nil
}

func (m *Memory) TouchUserAPIKey(_ context.Context, keyID string) error {
	m.mu.Lock()
	defer m.mu.Unlock()
	k, ok := m.apiKeys[keyID]
	if !ok {
		return store.ErrNotFound
	}
	now := time.Now().UTC()
	k.LastUsedAt = &now
	m.apiKeys[keyID] = k
	return nil
}

func (m *Memory) GetAgent(_ context.Context, tenantID, agentID string) (contracts.Agent, error) {
	m.mu.RLock()
	defer m.mu.RUnlock()
	a, ok := m.agents[agentID]
	if !ok || a.TenantID != tenantID {
		return contracts.Agent{}, store.ErrNotFound
	}
	return a, nil
}

func (m *Memory) CreateAgent(_ context.Context, a contracts.Agent) error {
	m.mu.Lock()
	defer m.mu.Unlock()
	if _, ok := m.agents[a.ID]; ok {
		return store.ErrConflict
	}
	now := time.Now().UTC()
	if a.CreatedAt.IsZero() {
		a.CreatedAt = now
	}
	if a.UpdatedAt.IsZero() {
		a.UpdatedAt = a.CreatedAt
	}
	m.agents[a.ID] = a
	return nil
}

func (m *Memory) UpdateAgent(_ context.Context, a contracts.Agent) error {
	m.mu.Lock()
	defer m.mu.Unlock()
	existing, ok := m.agents[a.ID]
	if !ok || existing.TenantID != a.TenantID {
		return store.ErrNotFound
	}
	a.CreatedAt = existing.CreatedAt
	a.UpdatedAt = time.Now().UTC()
	m.agents[a.ID] = a
	return nil
}

func (m *Memory) DeleteAgent(_ context.Context, tenantID, agentID string) error {
	m.mu.Lock()
	defer m.mu.Unlock()
	a, ok := m.agents[agentID]
	if !ok || a.TenantID != tenantID {
		return store.ErrNotFound
	}
	delete(m.agents, agentID)
	return nil
}

func (m *Memory) DeleteWorkspaceBindings(_ context.Context, workspaceID string) error {
	m.mu.Lock()
	defer m.mu.Unlock()
	for k, b := range m.channelWS {
		if b.WorkspaceID == workspaceID {
			delete(m.channelWS, k)
		}
	}
	for code, bc := range m.wsBindingCodes {
		if bc.code.WorkspaceID == workspaceID {
			delete(m.wsBindingCodes, code)
		}
	}
	return nil
}

func (m *Memory) DeleteSessionMembers(_ context.Context, tenantID, sessionID string) error {
	m.mu.Lock()
	defer m.mu.Unlock()
	for k, mem := range m.sessionMembers {
		if mem.TenantID == tenantID && mem.SessionID == sessionID {
			delete(m.sessionMembers, k)
		}
	}
	return nil
}
