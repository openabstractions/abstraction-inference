package inference

// DamagedPartWord ends a call that read a model part whose proof failed:
// the model's file on disk is damaged.
const DamagedPartWord = "part:proof_failed"

// DamagedModelSentence is the one sentence every surface of a call that
// DamagedPartWord ended gives: the HTTP windows, oa_inference_complete and
// the call's Activity row. model "" names no model.
func DamagedModelSentence(model string) string {
	if model == "" {
		return "The model's file on disk is damaged, and this answer was dropped."
	}
	return model + "'s file on disk is damaged, and this answer was dropped."
}
