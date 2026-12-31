package lru

import "testing"

func TestResizeEvictsLeastRecentlyUsed(t *testing.T) {
	c := New[string, int](WithSize[string, int](4))
	for i, k := range []string{"a", "b", "c", "d"} {
		c.Set(k, i)
	}
	if v, ok := c.Get("a"); !ok || v != 0 {
		t.Fatalf("unexpected get result: %v %v", v, ok)
	}

	c.Resize(2)
	if c.Exist("b") || c.Exist("c") {
		t.Fatal("least recently used entries were not evicted by Resize")
	}
	if !c.Exist("d") || !c.Exist("a") {
		t.Fatal("recently used entries were evicted by Resize")
	}

	c.Resize(4)
	c.Set("e", 4)
	c.Set("f", 5)
	c.Set("g", 6)
	if c.Exist("d") {
		t.Fatal("least recently used entry was not evicted after Resize grow")
	}
	for _, k := range []string{"a", "e", "f", "g"} {
		if !c.Exist(k) {
			t.Fatalf("entry %q should still be cached", k)
		}
	}
}
