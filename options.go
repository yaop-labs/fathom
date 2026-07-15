package fathom

type EncodeOptions struct {
	MinMotifSupport   int     `json:"min_motif_support"`
	RawThreshold      float64 `json:"raw_threshold"`
	ResidualThreshold float64 `json:"residual_threshold"`
	// KnownServices lists services the store has already observed; events
	// from any other service score as "unseen_service". Empty means no prior
	// knowledge: the unseen term is skipped entirely.
	KnownServices []string `json:"known_services,omitempty"`
}

func DefaultEncodeOptions() EncodeOptions {
	return EncodeOptions{
		MinMotifSupport:   3,
		RawThreshold:      3,
		ResidualThreshold: 1.5,
	}
}

func (o EncodeOptions) normalized() EncodeOptions {
	def := DefaultEncodeOptions()
	if o.MinMotifSupport <= 0 {
		o.MinMotifSupport = def.MinMotifSupport
	}
	if o.RawThreshold <= 0 {
		o.RawThreshold = def.RawThreshold
	}
	if o.ResidualThreshold <= 0 {
		o.ResidualThreshold = def.ResidualThreshold
	}
	return o
}
