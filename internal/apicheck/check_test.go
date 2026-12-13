package apicheck

import (
	"context"
	"net"
	"testing"
	"time"

	"github.com/go-logr/logr"
	. "github.com/onsi/ginkgo/v2"
	. "github.com/onsi/gomega"
	"google.golang.org/grpc"
	"google.golang.org/grpc/credentials/insecure"

	corev1 "k8s.io/api/core/v1"
	"k8s.io/client-go/tools/record"
	ctrl "sigs.k8s.io/controller-runtime"

	selfNodeRemediation "github.com/medik8s/self-node-remediation/v5/api"
	"github.com/medik8s/self-node-remediation/v5/internal/peerhealth"
	snrwebhook "github.com/medik8s/self-node-remediation/v5/internal/webhook/v1alpha1"
)

func TestApiCheck(t *testing.T) {
	RegisterFailHandler(Fail)
	RunSpecs(t, "ApiCheck Suite")
}

var _ = Describe("ApiConnectivityCheck", func() {
	var (
		apiCheck     *ApiConnectivityCheck
		config       *ApiConnectivityCheckConfig
		fakeRecorder *record.FakeRecorder
		log          logr.Logger
	)

	BeforeEach(func() {
		log = ctrl.Log.WithName("test")
		fakeRecorder = record.NewFakeRecorder(10)

		config = &ApiConnectivityCheckConfig{
			Log:                log,
			MyNodeName:         "test-node",
			ApiServerTimeout:   5 * time.Second,
			PeerRequestTimeout: 7 * time.Second,
			Recorder:           fakeRecorder,
		}

		apiCheck = &ApiConnectivityCheck{
			config: config,
		}
	})

	Describe("getEffectivePeerRequestTimeout", func() {
		Context("when PeerRequestTimeout is safe", func() {
			It("should return the configured PeerRequestTimeout", func() {
				// ApiServerTimeout=5s, PeerRequestTimeout=7s, MinimumBuffer=2s
				// 7s >= (5s + 2s), so it's safe
				effectiveTimeout := apiCheck.getEffectivePeerRequestTimeout()

				Expect(effectiveTimeout).To(Equal(7 * time.Second))

				// Should not emit any events
				Expect(len(fakeRecorder.Events)).To(Equal(0))
			})
		})

		Context("when PeerRequestTimeout is unsafe", func() {
			It("should return adjusted timeout and emit warning event", func() {
				config.PeerRequestTimeout = 6 * time.Second // Less than 5s + 2s = 7s

				effectiveTimeout := apiCheck.getEffectivePeerRequestTimeout()

				expectedMinimumTimeout := config.ApiServerTimeout + snrwebhook.MinimumBuffer // 7s
				Expect(effectiveTimeout).To(Equal(expectedMinimumTimeout))

				// Should emit a warning event
				Expect(len(fakeRecorder.Events)).To(Equal(1))
				event := <-fakeRecorder.Events
				Expect(event).To(ContainSubstring("Warning"))
				Expect(event).To(ContainSubstring("PeerTimeoutAdjusted"))
				Expect(event).To(ContainSubstring("6s")) // configured timeout
				Expect(event).To(ContainSubstring("5s")) // API server timeout
				Expect(event).To(ContainSubstring("7s")) // safe timeout
			})

		})

	})

	Describe("getHealthStatusFromPeer", func() {
		It("sends the peer a boot time derived from the uptime sampled during the request", func() {
			listener, err := net.Listen("tcp", "127.0.0.1:0")
			Expect(err).ToNot(HaveOccurred())
			peer := &recordingPeer{requests: make(chan *peerhealth.HealthRequest, 1)}
			server := grpc.NewServer()
			peerhealth.RegisterPeerHealthServer(server, peer)
			go func() {
				_ = server.Serve(listener)
			}()
			DeferCleanup(server.Stop)

			apiCheck.clientCreds = insecure.NewCredentials()
			apiCheck.config.PeerHealthPort = listener.Addr().(*net.TCPAddr).Port
			apiCheck.config.PeerDialTimeout = 5 * time.Second
			apiCheck.getUptime = func() (time.Duration, error) { return 7 * time.Second, nil }

			results := make(chan selfNodeRemediation.HealthCheckResponseCode, 1)
			before := time.Now()
			apiCheck.getHealthStatusFromPeer(corev1.PodIP{IP: "127.0.0.1"}, results)
			after := time.Now()

			var req *peerhealth.HealthRequest
			Eventually(peer.requests).Should(Receive(&req))
			// the boot time is the sample time minus the 7s uptime; the sample lies between before and after
			Expect(req.GetBootTimeUnixNano()).To(BeNumerically(">=", before.Add(-7*time.Second).UnixNano()))
			Expect(req.GetBootTimeUnixNano()).To(BeNumerically("<=", after.Add(-7*time.Second).UnixNano()))
		})
	})

})

// recordingPeer records the HealthRequest it receives and answers healthy
type recordingPeer struct {
	peerhealth.UnimplementedPeerHealthServer
	requests chan *peerhealth.HealthRequest
}

func (p *recordingPeer) IsHealthy(_ context.Context, req *peerhealth.HealthRequest) (*peerhealth.HealthResponse, error) {
	p.requests <- req
	return &peerhealth.HealthResponse{}, nil
}
