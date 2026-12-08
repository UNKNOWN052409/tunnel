package security

import (
	"sync"
	"testing"
	"time"
)

func FuzzAPIKeyOwnership(f *testing.F) {
	f.Add("key", "caller mutation", uint8(0))
	f.Add("second", "admin", uint8(1))
	f.Add("third", "revoked", uint8(2))
	f.Fuzz(func(t *testing.T, name, mutation string, surface uint8) {
		if name == "" {
			name = "nonempty"
		}
		m := NewAPIKeyManager()
		perms := []Permission{{Action: ActionRead, Resource: "task", Conditions: []Condition{{Attribute: "region", Operator: "eq", Value: "original"}}}}
		roles := []string{"reader"}
		raw, created, err := m.Generate(name, perms, roles, time.Hour)
		if err != nil {
			t.Fatal(err)
		}
		id := created.ID
		// Input slices, including nested conditions, are caller owned too.
		perms[0].Conditions[0].Value = mutation + "!"
		perms[0].Action = ActionAdminister
		roles[0] = "admin"
		var exposed *APIKey
		switch surface % 3 {
		case 0:
			exposed = created
		case 1:
			exposed, _ = m.Verify(raw)
		case 2:
			exposed = m.List()[0]
		}
		exposed.Name = mutation
		exposed.Revoked = true
		exposed.Expires = time.Unix(1, 0)
		exposed.Permissions[0].Action = ActionDelete
		exposed.Permissions[0].Conditions[0].Value = mutation + "!"
		exposed.Roles[0] = "admin"
		got, ok := m.Verify(raw)
		if !ok || got.Name != name || got.ID != id || got.Permissions[0].Action != ActionRead || got.Permissions[0].Conditions[0].Value != "original" || got.Roles[0] != "reader" {
			t.Fatal("caller mutation changed manager-owned authentication state")
		}
		if err := m.Revoke(id); err != nil {
			t.Fatal(err)
		}
		got.Revoked = false
		if _, ok := m.Verify(raw); ok {
			t.Fatal("caller mutation undid revocation")
		}
	})
}

func TestAPIKeyConcurrentOwnershipAndRevocation(t *testing.T) {
	m := NewAPIKeyManager()
	raw, key, err := m.Generate("concurrent", nil, nil, time.Hour)
	if err != nil {
		t.Fatal(err)
	}
	var wg sync.WaitGroup
	for i := 0; i < 8; i++ {
		wg.Add(1)
		go func() {
			defer wg.Done()
			for j := 0; j < 100; j++ {
				if k, ok := m.Verify(raw); ok {
					k.Name = "caller"
					k.Revoked = false
				}
				for _, k := range m.List() {
					k.LastUsed = time.Time{}
				}
			}
		}()
	}
	if err := m.Revoke(key.ID); err != nil {
		t.Fatal(err)
	}
	wg.Wait()
	if _, ok := m.Verify(raw); ok {
		t.Fatal("verification succeeded after revocation completed")
	}
}
