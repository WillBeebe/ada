// Package wake provides a strictly scoped, read-only-of-domain Eventum
// eventum.event/v1 adapter implementing self.WakeSink solely to emit
// deduplicated wake requests on affected subjects.
//
// This adapter performs no continuous scanning, never self-triggers reflection,
// requires no live Eventum daemon (emitters are injected behind EventEmitter),
// and stays dark unless Config.Flags.Reflection is true.
package wake
