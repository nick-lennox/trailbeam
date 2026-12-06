using System;
using System.Threading;

namespace Trailbeam.Sqs.Tests
{
    /// <summary>
    /// Holds calls inside a stub's HTTP layer so a test can overlap them on purpose: the Nth request to arrive waits
    /// there until the test releases it. The stubs answer on the calling thread, so start each call with Task.Run.
    /// </summary>
    internal sealed class Gate
    {
        private static readonly TimeSpan Limit = TimeSpan.FromSeconds(10);
        private readonly ManualResetEventSlim[] _arrived;
        private readonly ManualResetEventSlim[] _released;
        private int _count = -1;

        internal Gate(int calls)
        {
            _arrived = new ManualResetEventSlim[calls];
            _released = new ManualResetEventSlim[calls];
            for (int i = 0; i < calls; i++)
            {
                _arrived[i] = new ManualResetEventSlim();
                _released[i] = new ManualResetEventSlim();
            }
        }

        /// <summary>Called by the stub for each request: returns its arrival index once the test releases it.</summary>
        internal int Pass()
        {
            int n = Interlocked.Increment(ref _count);
            _arrived[n].Set();
            if (!_released[n].Wait(Limit))
            {
                throw new TimeoutException("call " + n + " was never released");
            }
            return n;
        }

        internal void Arrived(int n)
        {
            if (!_arrived[n].Wait(Limit))
            {
                throw new TimeoutException("call " + n + " never reached the stub");
            }
        }

        internal void Release(int n) => _released[n].Set();
    }
}
