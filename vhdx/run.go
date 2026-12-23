package vhdx

type PartialRun struct {
	Type  byte
	Count int64
}

// partialRunIter calls cb for each run of equal bits among the length bits that start at startIdx.
func partialRunIter(bitmap []byte, startIdx int64, length int64, cb func(*PartialRun) error) error {
	run := PartialRun{}
	for bitIdx := startIdx; bitIdx < startIdx+length; bitIdx++ {
		sectorType := (bitmap[bitIdx/8] >> (bitIdx % 8)) & 1
		if run.Count > 0 && sectorType != run.Type {
			if err := cb(&run); err != nil {
				return err
			}
			run.Count = 0
		}
		run.Type = sectorType
		run.Count++
	}

	if run.Count > 0 {
		return cb(&run)
	}

	return nil
}
