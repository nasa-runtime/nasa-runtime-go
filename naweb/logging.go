package naweb

import (
	"sync/atomic"

	"nasa/nalog"
)

var webLogger = nalog.For("naweb")
var webSequence atomic.Uint64
var routeConstructorFault nalog.EventGate
