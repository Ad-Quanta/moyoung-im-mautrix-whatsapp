package inboxservice

import (
	"encoding/json"
	"testing"
)

func TestProfileWithNameKeepsExistingFields(t *testing.T) {
	updated, changed, err := profileWithName(json.RawMessage(`{"phone":"+8613812345678","custom":true}`), "张三")
	if err != nil || !changed {
		t.Fatalf("updated=%s changed=%v err=%v", updated, changed, err)
	}
	var profile map[string]any
	if err = json.Unmarshal(updated, &profile); err != nil {
		t.Fatal(err)
	}
	if profile["name"] != "张三" || profile["phone"] != "+8613812345678" || profile["custom"] != true {
		t.Fatalf("profile=%v", profile)
	}
	if _, changed, err = profileWithName(updated, "张三"); err != nil || changed {
		t.Fatalf("重复名称 changed=%v err=%v", changed, err)
	}
}

func TestPhoneLikeRejectsAccountNameCandidates(t *testing.T) {
	if !phoneLike("+86 158-1450-0799") || phoneLike("张三") || phoneLike("12345") {
		t.Fatal("电话号码判断不符合预期")
	}
}
