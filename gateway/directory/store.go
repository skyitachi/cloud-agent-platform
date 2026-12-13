// Package directory owns tenants, users, memberships, and agents.
package directory

import (
	"context"
	"time"

	"gateway/contracts"
)

// Store is the tenant/user/agent directory.
type Store interface {
	GetUser(ctx context.Context, userID string) (contracts.User, error)
	GetTenant(ctx context.Context, tenantID string) (contracts.Tenant, error)
	ListTenantsForUser(ctx context.Context, userID string) ([]contracts.Tenant, error)
	ListMembers(ctx context.Context, tenantID string) ([]contracts.Member, error)
	GetMembership(ctx context.Context, tenantID, userID string) (string, error)
	EnsureUser(ctx context.Context, tenantID, email, displayName string) (contracts.User, error)
	AddMember(ctx context.Context, tenantID, userID, role string) error
	UpdateMemberRole(ctx context.Context, tenantID, userID, role string) error
	RemoveMember(ctx context.Context, tenantID, userID string) error
	ListAgents(ctx context.Context, tenantID string) ([]contracts.Agent, error)

	// External channel identity and conversation bindings.
	GetIdentityLink(ctx context.Context, provider, externalUID string) (contracts.IdentityLink, error)
	CreateIdentityLink(ctx context.Context, link contracts.IdentityLink) error
	CreateBindingCode(ctx context.Context, code string, tenantID, userID, provider string, expiresAt time.Time) error
	ConsumeBindingCode(ctx context.Context, code, provider string) (contracts.IdentityLink, error)
	GetChannelBinding(ctx context.Context, provider, channelID, threadID string) (contracts.ChannelBinding, error)
	CreateChannelBinding(ctx context.Context, binding contracts.ChannelBinding) error
}

// ValidRole reports whether role is a tenant membership role.
func ValidRole(role string) bool {
	switch role {
	case "owner", "admin", "member", "viewer":
		return true
	default:
		return false
	}
}
