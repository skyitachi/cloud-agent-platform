package contracts

import "time"

// Skill is a tenant-scoped reusable instruction package.
type Skill struct {
	ID             string    `json:"skill_id"`
	TenantID       string    `json:"tenant_id"`
	Name           string    `json:"name"`
	Description    string    `json:"description,omitempty"`
	CurrentVersion int64     `json:"current_version"`
	CreatedBy      string    `json:"created_by,omitempty"`
	CreatedAt      time.Time `json:"created_at"`
	UpdatedAt      time.Time `json:"updated_at"`
}

// SkillFile is a small text file bundled with a skill version.
type SkillFile struct {
	Path    string `json:"path"`
	Content string `json:"content"`
}

// SkillVersion is one immutable revision of a skill.
type SkillVersion struct {
	ID             string      `json:"id"`
	TenantID       string      `json:"tenant_id"`
	SkillID        string      `json:"skill_id"`
	Version        int64       `json:"version"`
	InstructionsMD string      `json:"instructions_md,omitempty"`
	Files          []SkillFile `json:"files,omitempty"`
	CreatedAt      time.Time   `json:"created_at"`
}
