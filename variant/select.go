package variant

import "net/http"

// Candidate identifies a stored representation without opening its body.
type Candidate struct {
	ID         Identity
	Generation uint64
}

type Selection struct {
	Index    int
	Compared int
	Matches  int
}

func Select(candidates []Candidate, headers http.Header) Selection {
	result := Selection{Index: -1}
	for i, candidate := range candidates {
		result.Compared++
		if !candidate.ID.Matches(headers) {
			continue
		}
		result.Matches++
		if result.Index < 0 || newer(candidate, candidates[result.Index]) {
			result.Index = i
		}
	}
	return result
}

func newer(left, right Candidate) bool {
	if left.Generation != right.Generation {
		return left.Generation > right.Generation
	}
	return left.ID.Key < right.ID.Key
}
