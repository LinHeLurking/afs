package afsproxy

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"log"
	"math"
	"math/rand"
	"net"
	"net/http"
	"os"
	"sort"
	"strconv"
	"strings"
	"sync"
	"sync/atomic"
	"time"

	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/credentials/insecure"
	"google.golang.org/grpc/status"
	"google.golang.org/protobuf/types/known/durationpb"

	"github.com/reyoung/afs/pkg/afsletpb"
	"github.com/reyoung/afs/pkg/afsproxypb"
	"github.com/reyoung/afs/pkg/discoverypb"
	"github.com/reyoung/afs/pkg/layerstorepb"
	"github.com/reyoung/afs/pkg/registry"
)

const (
	defaultDialTimeout   = 3 * time.Second
	defaultStatusTimeout = 2 * time.Second
	defaultBackoff       = 50 * time.Millisecond
)

var (
	errNoAfsletResolved = errors.New("no afslet endpoints resolved")
	errNoCapacityNow    = errors.New("no afslet currently has enough available resources")
	errNoCapacityEver   = errors.New("requested resources exceed all afslet service limits")
)

type Config struct {
	AfsletTarget      string
	ProxyPeersTarget  string
	DiscoveryTarget   string
	NodeID            string
	DialTimeout       time.Duration
	StatusTimeout     time.Duration
	DefaultBackoff    time.Duration
	HTTPClientTimeout time.Duration
	PrefetchReplicas  int           // number of nodes to warm per image (default 3)
	HeartbeatInterval time.Duration // expected grpcd heartbeat interval (used for p2p_wait_timeout)
	RegistryAuthPairs []RegistryAuthPair
}

// RegistryAuthPair holds registry auth credentials for proxy's registry client.
type RegistryAuthPair struct {
	Registry    string
	Username    string
	Password    string
	BearerToken string
}

type Service struct {
	afsletpb.UnimplementedAfsletServer
	afsproxypb.UnimplementedAfsProxyServer

	afsletTarget      string
	proxyPeersTarget  string
	discoveryTarget   string
	nodeID            string
	dialTimeout       time.Duration
	statusTimeout     time.Duration
	defaultBackoff    time.Duration
	httpClientTimeout time.Duration
	prefetchReplicas  int
	heartbeatInterval time.Duration
	registryAuthPairs []RegistryAuthPair

	dispatching atomic.Int64

	randMu sync.Mutex
	rand   *rand.Rand

	requestSeq atomic.Int64
}

type backendCandidate struct {
	address string
	status  *afsletpb.GetRuntimeStatusResponse
}

type localDispatchResponse struct {
	NodeID           string `json:"node_id"`
	LocalDispatching int64  `json:"local_dispatching"`
}

type dispatchStatusResponse struct {
	NodeID             string `json:"node_id"`
	IncludeCluster     bool   `json:"include_cluster"`
	LocalDispatching   int64  `json:"local_dispatching"`
	ClusterDispatching int64  `json:"cluster_dispatching"`
	QueriedPeers       int    `json:"queried_peers"`
	PeerErrors         int    `json:"peer_errors"`
}

func NewService(cfg Config) *Service {
	if cfg.PrefetchReplicas <= 0 {
		cfg.PrefetchReplicas = 3
	}
	if cfg.HeartbeatInterval <= 0 {
		cfg.HeartbeatInterval = 10 * time.Second
	}
	s := &Service{
		afsletTarget:      strings.TrimSpace(cfg.AfsletTarget),
		proxyPeersTarget:  strings.TrimSpace(cfg.ProxyPeersTarget),
		discoveryTarget:   strings.TrimSpace(cfg.DiscoveryTarget),
		nodeID:            strings.TrimSpace(cfg.NodeID),
		dialTimeout:       cfg.DialTimeout,
		statusTimeout:     cfg.StatusTimeout,
		defaultBackoff:    cfg.DefaultBackoff,
		httpClientTimeout: cfg.HTTPClientTimeout,
		prefetchReplicas:  cfg.PrefetchReplicas,
		heartbeatInterval: cfg.HeartbeatInterval,
		registryAuthPairs: append([]RegistryAuthPair(nil), cfg.RegistryAuthPairs...),
		rand:              rand.New(rand.NewSource(time.Now().UnixNano())),
	}
	if s.afsletTarget == "" {
		s.afsletTarget = "127.0.0.1:61051"
	}
	if s.nodeID == "" {
		host, _ := os.Hostname()
		if host == "" {
			host = "afs-proxy"
		}
		s.nodeID = fmt.Sprintf("%s-%d", host, os.Getpid())
	}
	if s.dialTimeout <= 0 {
		s.dialTimeout = defaultDialTimeout
	}
	if s.statusTimeout <= 0 {
		s.statusTimeout = defaultStatusTimeout
	}
	if s.defaultBackoff <= 0 {
		s.defaultBackoff = defaultBackoff
	}
	if s.httpClientTimeout <= 0 {
		s.httpClientTimeout = s.statusTimeout
	}
	return s
}

func (s *Service) Execute(stream afsletpb.Afslet_ExecuteServer) error {
	reqID := s.requestSeq.Add(1)
	logPrefix := fmt.Sprintf("[proxy-exec req=%d]", reqID)

	firstReq, recvErr := stream.Recv()
	if recvErr == io.EOF {
		log.Printf("%s missing first frame: eof", logPrefix)
		return status.Error(codes.InvalidArgument, "missing start request")
	}
	if recvErr != nil {
		log.Printf("%s failed to recv first frame: %v", logPrefix, recvErr)
		return recvErr
	}
	startPayload, ok := firstReq.GetPayload().(*afsletpb.ExecuteRequest_Start)
	if !ok || startPayload.Start == nil {
		log.Printf("%s invalid first frame: not start", logPrefix)
		return status.Error(codes.InvalidArgument, "first request must be start")
	}
	start := startPayload.Start
	cpu := start.GetCpuCores()
	if cpu <= 0 {
		log.Printf("%s invalid cpu_cores=%d", logPrefix, cpu)
		return status.Error(codes.InvalidArgument, "start.cpu_cores must be > 0")
	}
	memoryMB := start.GetMemoryMb()
	if memoryMB <= 0 {
		log.Printf("%s invalid memory_mb=%d", logPrefix, memoryMB)
		return status.Error(codes.InvalidArgument, "start.memory_mb must be > 0")
	}
	if strings.TrimSpace(start.GetImage()) == "" {
		log.Printf("%s missing image", logPrefix)
		return status.Error(codes.InvalidArgument, "start.image is required")
	}
	if len(start.GetCommand()) == 0 {
		log.Printf("%s missing command", logPrefix)
		return status.Error(codes.InvalidArgument, "start.command is required")
	}

	maxRetries := start.GetProxyDispatchMaxRetries()
	if maxRetries < 0 {
		log.Printf("%s invalid max_retries=%d", logPrefix, maxRetries)
		return status.Error(codes.InvalidArgument, "start.proxy_dispatch_max_retries must be >= 0")
	}
	backoff := time.Duration(start.GetProxyDispatchBackoffMs()) * time.Millisecond
	if backoff <= 0 {
		backoff = s.defaultBackoff
	}
	log.Printf("%s start image=%s tag=%s cpu=%d memory_mb=%d cmd=%q max_retries=%d backoff=%s", logPrefix, start.GetImage(), start.GetTag(), cpu, memoryMB, start.GetCommand(), maxRetries, backoff)

	s.dispatching.Add(1)
	defer s.dispatching.Add(-1)

	var failures int64
	var backendConn *grpc.ClientConn
	var backendStream afsletpb.Afslet_ExecuteClient
	var acceptedResp *afsletpb.ExecuteResponse
	for {
		attempt := failures + 1
		candidate, selErr := s.selectCandidate(stream.Context(), cpu, memoryMB)
		if selErr == nil {
			log.Printf("%s attempt=%d selected backend=%s", logPrefix, attempt, candidate.address)
			conn, down, accepted, runErr := s.dispatchHandshake(stream.Context(), candidate.address, firstReq)
			if runErr == nil {
				backendConn = conn
				backendStream = down
				acceptedResp = accepted
				log.Printf("%s attempt=%d handshake ok backend=%s", logPrefix, attempt, candidate.address)
				break
			}
			if conn != nil {
				_ = conn.Close()
			}
			log.Printf("%s attempt=%d handshake failed backend=%s retryable=%t err=%v", logPrefix, attempt, candidate.address, isRetryableDispatchError(runErr), runErr)
			if !isRetryableDispatchError(runErr) {
				return runErr
			}
			selErr = runErr
		} else {
			log.Printf("%s attempt=%d no candidate: %v", logPrefix, attempt, selErr)
		}

		if errors.Is(selErr, errNoCapacityEver) {
			log.Printf("%s reject permanently: requested cpu=%d memory_mb=%d exceeds cluster limits", logPrefix, cpu, memoryMB)
			return status.Errorf(codes.InvalidArgument, "cannot run request cpu=%d memory_mb=%d: %v", cpu, memoryMB, selErr)
		}
		failures++
		if maxRetries > 0 && failures > maxRetries {
			log.Printf("%s retries exhausted failures=%d last_err=%v", logPrefix, failures, selErr)
			return status.Errorf(codes.Unavailable, "dispatch retries exhausted after %d failures: %v", failures, selErr)
		}
		waitFor := s.computeBackoff(backoff, failures)
		log.Printf("%s attempt=%d backoff=%s before retry", logPrefix, attempt, waitFor)
		if waitErr := sleepWithContext(stream.Context(), waitFor); waitErr != nil {
			log.Printf("%s canceled during backoff: %v", logPrefix, waitErr)
			return waitErr
		}
	}
	defer backendConn.Close()

	if err := stream.Send(acceptedResp); err != nil {
		log.Printf("%s failed to send accepted response: %v", logPrefix, err)
		return err
	}
	log.Printf("%s accepted marker forwarded to client", logPrefix)

	uploadErrCh := make(chan error, 1)
	go func() {
		uploadErrCh <- forwardClientRequests(stream, backendStream)
	}()

	respFrames := 0
	for {
		resp, err := backendStream.Recv()
		if err == io.EOF {
			log.Printf("%s backend stream closed after %d response frames", logPrefix, respFrames)
			break
		}
		if err != nil {
			log.Printf("%s backend recv error after %d response frames: %v", logPrefix, respFrames, err)
			return err
		}
		respFrames++
		if sendErr := stream.Send(resp); sendErr != nil {
			log.Printf("%s failed to forward response frame=%d: %v", logPrefix, respFrames, sendErr)
			return sendErr
		}
	}
	if err := <-uploadErrCh; err != nil {
		log.Printf("%s upload forwarding error: %v", logPrefix, err)
		return err
	}
	log.Printf("%s completed successfully", logPrefix)
	return nil
}

func (s *Service) GetRuntimeStatus(ctx context.Context, req *afsletpb.GetRuntimeStatusRequest) (*afsletpb.GetRuntimeStatusResponse, error) {
	return nil, status.Error(codes.Unimplemented, "afs_proxy does not implement GetRuntimeStatus")
}

func (s *Service) Status(req *afsproxypb.StatusRequest, stream afsproxypb.AfsProxy_StatusServer) error {
	includeLayerstores := true
	includeAfslets := true
	if req != nil {
		includeLayerstores = req.GetIncludeLayerstores()
		includeAfslets = req.GetIncludeAfslets()
	}

	var layerstoreCount int64
	var afsletCount int64
	var afsletReachable int64
	var totalLayers int64

	if includeLayerstores {
		services, err := s.fetchLayerstoreServices(stream.Context())
		if err != nil {
			_ = stream.Send(&afsproxypb.StatusResponse{
				Payload: &afsproxypb.StatusResponse_Error{
					Error: &afsproxypb.StatusError{
						Source:  "discovery",
						Message: err.Error(),
					},
				},
			})
		} else {
			layerstoreCount = int64(len(services))
			for _, inst := range services {
				totalLayers += int64(len(inst.GetLayers()))
				if err := stream.Send(&afsproxypb.StatusResponse{
					Payload: &afsproxypb.StatusResponse_Layerstore{Layerstore: inst},
				}); err != nil {
					return err
				}
			}
		}
	}

	if includeAfslets {
		addresses, err := resolveHostPorts(stream.Context(), s.afsletTarget)
		if err != nil {
			_ = stream.Send(&afsproxypb.StatusResponse{
				Payload: &afsproxypb.StatusResponse_Error{
					Error: &afsproxypb.StatusError{
						Source:  "afslet_resolve",
						Message: err.Error(),
					},
				},
			})
		} else {
			afsletCount = int64(len(addresses))
			for _, addr := range addresses {
				inst := &afsproxypb.AfsletInstance{Endpoint: addr}
				st, serr := s.fetchRuntimeStatus(stream.Context(), addr)
				if serr != nil {
					inst.Reachable = false
					inst.Error = serr.Error()
				} else {
					afsletReachable++
					inst.Reachable = true
					inst.RunningContainers = st.GetRunningContainers()
					inst.LimitCpuCores = st.GetLimitCpuCores()
					inst.LimitMemoryMb = st.GetLimitMemoryMb()
					inst.UsedCpuCores = st.GetUsedCpuCores()
					inst.UsedMemoryMb = st.GetUsedMemoryMb()
					inst.AvailableCpuCores = st.GetAvailableCpuCores()
					inst.AvailableMemoryMb = st.GetAvailableMemoryMb()
				}
				if err := stream.Send(&afsproxypb.StatusResponse{
					Payload: &afsproxypb.StatusResponse_Afslet{Afslet: inst},
				}); err != nil {
					return err
				}
			}
		}
	}

	return stream.Send(&afsproxypb.StatusResponse{
		Payload: &afsproxypb.StatusResponse_Summary{
			Summary: &afsproxypb.StatusSummary{
				LayerstoreInstances: layerstoreCount,
				AfsletInstances:     afsletCount,
				AfsletReachable:     afsletReachable,
				TotalLayers:         totalLayers,
			},
		},
	})
}

func (s *Service) HandleStatusHTTP(w http.ResponseWriter, r *http.Request) {
	if r.URL.Path != "/status" && r.URL.Path != "/dispatching" {
		http.NotFound(w, r)
		return
	}
	includeCluster := parseBoolDefaultTrue(r.URL.Query().Get("include_cluster"))

	local := s.dispatching.Load()
	resp := dispatchStatusResponse{
		NodeID:           s.nodeID,
		IncludeCluster:   includeCluster,
		LocalDispatching: local,
	}
	if !includeCluster {
		resp.ClusterDispatching = local
		writeJSON(w, http.StatusOK, resp)
		return
	}
	if strings.TrimSpace(s.proxyPeersTarget) == "" {
		resp.ClusterDispatching = local
		writeJSON(w, http.StatusOK, resp)
		return
	}

	totalByNode := map[string]int64{s.nodeID: local}
	peers, err := resolveHostPorts(r.Context(), s.proxyPeersTarget)
	if err != nil {
		log.Printf("[proxy-status] resolve peers target=%s failed: %v", s.proxyPeersTarget, err)
		resp.ClusterDispatching = local
		resp.PeerErrors = 1
		writeJSON(w, http.StatusOK, resp)
		return
	}
	resp.QueriedPeers = len(peers)

	client := &http.Client{Timeout: s.httpClientTimeout}
	for _, peer := range peers {
		peerResp, perr := s.queryPeerDispatching(r.Context(), client, peer)
		if perr != nil {
			log.Printf("[proxy-status] peer query failed peer=%s err=%v", peer, perr)
			resp.PeerErrors++
			continue
		}
		log.Printf("[proxy-status] peer=%s node=%s local_dispatching=%d", peer, peerResp.NodeID, peerResp.LocalDispatching)
		totalByNode[peerResp.NodeID] = peerResp.LocalDispatching
	}
	for _, v := range totalByNode {
		resp.ClusterDispatching += v
	}
	writeJSON(w, http.StatusOK, resp)
}

func (s *Service) queryPeerDispatching(ctx context.Context, client *http.Client, peerAddr string) (*localDispatchResponse, error) {
	req, err := http.NewRequestWithContext(ctx, http.MethodGet, "http://"+peerAddr+"/status?include_cluster=false", nil)
	if err != nil {
		return nil, err
	}
	res, err := client.Do(req)
	if err != nil {
		return nil, err
	}
	defer res.Body.Close()
	if res.StatusCode != http.StatusOK {
		return nil, fmt.Errorf("peer status=%d", res.StatusCode)
	}
	var out localDispatchResponse
	if err := json.NewDecoder(io.LimitReader(res.Body, 1<<20)).Decode(&out); err != nil {
		return nil, err
	}
	if strings.TrimSpace(out.NodeID) == "" {
		return nil, fmt.Errorf("peer response missing node_id")
	}
	return &out, nil
}

func (s *Service) selectCandidate(ctx context.Context, cpu int64, memoryMB int64) (*backendCandidate, error) {
	addresses, err := resolveHostPorts(ctx, s.afsletTarget)
	if err != nil {
		log.Printf("[proxy-select] resolve target=%s failed: %v", s.afsletTarget, err)
		return nil, err
	}
	if len(addresses) == 0 {
		log.Printf("[proxy-select] resolve target=%s returned 0 addresses", s.afsletTarget)
		return nil, errNoAfsletResolved
	}

	candidates := make([]backendCandidate, 0, len(addresses))
	maxCPU := int64(0)
	maxMem := int64(0)
	observed := 0
	for _, addr := range addresses {
		st, err := s.fetchRuntimeStatus(ctx, addr)
		if err != nil {
			log.Printf("[proxy-select] status failed backend=%s err=%v", addr, err)
			continue
		}
		observed++
		if st.GetLimitCpuCores() > maxCPU {
			maxCPU = st.GetLimitCpuCores()
		}
		if st.GetLimitMemoryMb() > maxMem {
			maxMem = st.GetLimitMemoryMb()
		}
		if st.GetLimitCpuCores() < cpu || st.GetLimitMemoryMb() < memoryMB {
			continue
		}
		if st.GetAvailableCpuCores() < cpu || st.GetAvailableMemoryMb() < memoryMB {
			continue
		}
		candidates = append(candidates, backendCandidate{address: addr, status: st})
	}

	if len(candidates) == 0 {
		log.Printf("[proxy-select] no candidates requested cpu=%d memory_mb=%d resolved=%d observed=%d max_limit_cpu=%d max_limit_mem=%d", cpu, memoryMB, len(addresses), observed, maxCPU, maxMem)
		if observed > 0 && (maxCPU < cpu || maxMem < memoryMB) {
			return nil, errNoCapacityEver
		}
		return nil, errNoCapacityNow
	}
	picked := s.pickByPowerOfTwoChoices(candidates)
	log.Printf("[proxy-select] picked backend=%s requested cpu=%d memory_mb=%d candidates=%d resolved=%d observed=%d backend_used_cpu=%d/%d backend_used_mem=%d/%d",
		picked.address, cpu, memoryMB, len(candidates), len(addresses), observed,
		picked.status.GetUsedCpuCores(), picked.status.GetLimitCpuCores(),
		picked.status.GetUsedMemoryMb(), picked.status.GetLimitMemoryMb(),
	)
	return &picked, nil
}

func (s *Service) pickByPowerOfTwoChoices(candidates []backendCandidate) backendCandidate {
	if len(candidates) == 1 {
		return candidates[0]
	}
	i := s.randIndex(len(candidates))
	j := s.randIndex(len(candidates) - 1)
	if j >= i {
		j++
	}
	a := candidates[i]
	b := candidates[j]
	if candidateLoad(a) <= candidateLoad(b) {
		return a
	}
	return b
}

func candidateLoad(c backendCandidate) float64 {
	cpuLoad := ratio(c.status.GetUsedCpuCores(), c.status.GetLimitCpuCores())
	memLoad := ratio(c.status.GetUsedMemoryMb(), c.status.GetLimitMemoryMb())
	if cpuLoad > memLoad {
		return cpuLoad
	}
	return memLoad
}

func ratio(num int64, den int64) float64 {
	if den <= 0 {
		return math.Inf(1)
	}
	if num <= 0 {
		return 0
	}
	return float64(num) / float64(den)
}

func (s *Service) randIndex(n int) int {
	s.randMu.Lock()
	defer s.randMu.Unlock()
	return s.rand.Intn(n)
}

func (s *Service) fetchRuntimeStatus(ctx context.Context, addr string) (*afsletpb.GetRuntimeStatusResponse, error) {
	dialCtx, dialCancel := context.WithTimeout(ctx, s.dialTimeout)
	defer dialCancel()
	conn, err := grpc.DialContext(dialCtx, addr, grpc.WithTransportCredentials(insecure.NewCredentials()), grpc.WithBlock())
	if err != nil {
		return nil, err
	}
	defer conn.Close()

	client := afsletpb.NewAfsletClient(conn)
	callCtx, callCancel := context.WithTimeout(ctx, s.statusTimeout)
	defer callCancel()
	return client.GetRuntimeStatus(callCtx, &afsletpb.GetRuntimeStatusRequest{})
}

func (s *Service) fetchLayerstoreServices(ctx context.Context) ([]*afsproxypb.LayerstoreInstance, error) {
	if strings.TrimSpace(s.discoveryTarget) == "" {
		return nil, fmt.Errorf("discovery target is empty")
	}
	targets, err := resolveHostPorts(ctx, s.discoveryTarget)
	if err != nil {
		return nil, err
	}
	var lastErr error
	for _, target := range targets {
		dialCtx, cancel := context.WithTimeout(ctx, s.dialTimeout)
		conn, err := grpc.DialContext(dialCtx, target, grpc.WithTransportCredentials(insecure.NewCredentials()), grpc.WithBlock())
		cancel()
		if err != nil {
			lastErr = err
			continue
		}
		client := discoverypb.NewServiceDiscoveryClient(conn)
		callCtx, callCancel := context.WithTimeout(ctx, s.statusTimeout)
		resp, err := client.FindImage(callCtx, &discoverypb.FindImageRequest{})
		callCancel()
		_ = conn.Close()
		if err != nil {
			lastErr = err
			continue
		}

		out := make([]*afsproxypb.LayerstoreInstance, 0, len(resp.GetServices()))
		for _, svc := range resp.GetServices() {
			layerInfos := make([]*afsproxypb.LayerInfo, 0, len(svc.GetLayerStats()))
			if len(svc.GetLayerStats()) > 0 {
				for _, ls := range svc.GetLayerStats() {
					layerInfos = append(layerInfos, &afsproxypb.LayerInfo{
						Digest:  ls.GetDigest(),
						AfsSize: ls.GetAfsSize(),
					})
				}
			} else {
				for _, digest := range svc.GetLayerDigests() {
					layerInfos = append(layerInfos, &afsproxypb.LayerInfo{Digest: digest})
				}
			}
			out = append(out, &afsproxypb.LayerstoreInstance{
				NodeId:        svc.GetNodeId(),
				Endpoint:      svc.GetEndpoint(),
				LastSeenUnix:  svc.GetLastSeenUnix(),
				CacheMaxBytes: svc.GetCacheMaxBytes(),
				Layers:        layerInfos,
				CachedImages:  append([]string(nil), svc.GetCachedImages()...),
			})
		}
		return out, nil
	}
	if lastErr != nil {
		return nil, lastErr
	}
	return nil, fmt.Errorf("no discovery targets available")
}

func (s *Service) dispatchHandshake(ctx context.Context, backendAddr string, startReq *afsletpb.ExecuteRequest) (*grpc.ClientConn, afsletpb.Afslet_ExecuteClient, *afsletpb.ExecuteResponse, error) {
	log.Printf("[proxy-dispatch] dialing backend=%s", backendAddr)
	dialCtx, dialCancel := context.WithTimeout(ctx, s.dialTimeout)
	defer dialCancel()
	conn, err := grpc.DialContext(dialCtx, backendAddr, grpc.WithTransportCredentials(insecure.NewCredentials()), grpc.WithBlock())
	if err != nil {
		log.Printf("[proxy-dispatch] dial failed backend=%s err=%v", backendAddr, err)
		return nil, nil, nil, err
	}

	backend := afsletpb.NewAfsletClient(conn)
	backendStream, err := backend.Execute(ctx)
	if err != nil {
		log.Printf("[proxy-dispatch] open stream failed backend=%s err=%v", backendAddr, err)
		return conn, nil, nil, err
	}
	if err := backendStream.Send(startReq); err != nil {
		log.Printf("[proxy-dispatch] send start failed backend=%s err=%v", backendAddr, err)
		return conn, nil, nil, err
	}

	firstResp, err := backendStream.Recv()
	if err != nil {
		log.Printf("[proxy-dispatch] recv accepted failed backend=%s err=%v", backendAddr, err)
		return conn, nil, nil, err
	}
	acc, ok := firstResp.GetPayload().(*afsletpb.ExecuteResponse_Accepted)
	if !ok || !acc.Accepted.GetAccepted() {
		log.Printf("[proxy-dispatch] backend=%s did not accept", backendAddr)
		return conn, nil, nil, fmt.Errorf("backend %s did not return accepted marker", backendAddr)
	}
	log.Printf("[proxy-dispatch] backend=%s accepted request", backendAddr)
	return conn, backendStream, firstResp, nil
}

func forwardClientRequests(clientStream afsletpb.Afslet_ExecuteServer, backendStream afsletpb.Afslet_ExecuteClient) error {
	for {
		req, err := clientStream.Recv()
		if err == io.EOF {
			return backendStream.CloseSend()
		}
		if err != nil {
			return err
		}
		if sendErr := backendStream.Send(req); sendErr != nil {
			return sendErr
		}
	}
}

func isRetryableDispatchError(err error) bool {
	if err == nil {
		return false
	}
	st, ok := status.FromError(err)
	if !ok {
		return true
	}
	switch st.Code() {
	case codes.InvalidArgument, codes.PermissionDenied, codes.Unimplemented:
		return false
	default:
		return true
	}
}

func resolveHostPorts(ctx context.Context, target string) ([]string, error) {
	target = strings.TrimSpace(target)
	if target == "" {
		return nil, errNoAfsletResolved
	}
	host, port, err := net.SplitHostPort(target)
	if err != nil {
		return nil, err
	}
	if ip := net.ParseIP(host); ip != nil {
		return []string{target}, nil
	}
	ips, err := net.DefaultResolver.LookupIPAddr(ctx, host)
	if err != nil {
		return nil, err
	}
	seen := map[string]struct{}{}
	out := make([]string, 0, len(ips))
	for _, ip := range ips {
		if strings.TrimSpace(ip.IP.String()) == "" {
			continue
		}
		addr := net.JoinHostPort(ip.IP.String(), port)
		if _, ok := seen[addr]; ok {
			continue
		}
		seen[addr] = struct{}{}
		out = append(out, addr)
	}
	if len(out) == 0 {
		return nil, errNoAfsletResolved
	}
	return out, nil
}

func parseBoolDefaultTrue(v string) bool {
	trimmed := strings.TrimSpace(v)
	if trimmed == "" {
		return true
	}
	b, err := strconv.ParseBool(trimmed)
	if err == nil {
		return b
	}
	return trimmed == "1"
}

func (s *Service) computeBackoff(base time.Duration, failures int64) time.Duration {
	if base <= 0 {
		base = defaultBackoff
	}
	linear := time.Duration(failures) * base
	jitter := time.Duration(s.randIndex(int(base.Microseconds()+1))) * time.Microsecond
	return linear + jitter
}

func sleepWithContext(ctx context.Context, d time.Duration) error {
	if d <= 0 {
		return nil
	}
	t := time.NewTimer(d)
	defer t.Stop()
	select {
	case <-ctx.Done():
		return ctx.Err()
	case <-t.C:
		return nil
	}
}

func writeJSON(w http.ResponseWriter, statusCode int, v any) {
	w.Header().Set("Content-Type", "application/json")
	w.WriteHeader(statusCode)
	_ = json.NewEncoder(w).Encode(v)
}

// PrefetchImage warms the image on a set of layerstore nodes.
// It selects a seed node to pull from registry (force_p2p=false), then warms
// the remaining nodes via P2P (force_p2p=true) concurrently.
func (s *Service) PrefetchImage(ctx context.Context, req *afsproxypb.PrefetchImageRequest) (*afsproxypb.PrefetchImageResponse, error) {
	if req == nil || strings.TrimSpace(req.GetImage()) == "" {
		return nil, status.Error(codes.InvalidArgument, "image is required")
	}

	// 1. Parse overall timeout
	timeout := 10 * time.Minute
	if d := req.GetTimeout().AsDuration(); d > 0 {
		timeout = d
	}
	ctx, cancel := context.WithTimeout(ctx, timeout)
	defer cancel()
	deadline, _ := ctx.Deadline()

	// 2. Fetch full layerstore node list from discovery
	instances, err := s.fetchLayerstoreServices(ctx)
	if err != nil {
		return nil, status.Errorf(codes.Unavailable, "list nodes: %v", err)
	}
	if len(instances) == 0 {
		return &afsproxypb.PrefetchImageResponse{}, nil
	}

	// 3. Query manifest to get total compressed size for space filtering
	totalCompressed, err := s.fetchTotalCompressedSize(ctx, req.GetImage(), req.GetTag())
	if err != nil {
		log.Printf("[prefetch] warning: manifest fetch failed image=%s tag=%s: %v; skipping space filter", req.GetImage(), req.GetTag(), err)
		totalCompressed = 0
	}

	// 4. Filter nodes by available space (need at least 5x compressed size)
	var candidates []*afsproxypb.LayerstoreInstance
	if totalCompressed > 0 {
		candidates = filterByAvailSpace(instances, totalCompressed*5)
	} else {
		candidates = append([]*afsproxypb.LayerstoreInstance(nil), instances...)
	}
	if len(candidates) == 0 {
		candidates = append([]*afsproxypb.LayerstoreInstance(nil), instances...)
	}

	// 5. Sort by node_id and take top N
	candidates = topNByNodeID(candidates, s.prefetchReplicas)

	// 6. Select seed node
	seed, rest := selectSeed(candidates, s.nodeID, s.heartbeatInterval)

	// 7. Warm seed node (force_p2p=false, pull from registry)
	log.Printf("[prefetch] warming seed node=%s image=%s tag=%s", seed.GetNodeId(), req.GetImage(), req.GetTag())
	seedErr := s.prefetchOneNode(ctx, seed, req.GetImage(), req.GetTag(), false, 0)
	if seedErr != nil {
		log.Printf("[prefetch] seed node=%s failed: %v", seed.GetNodeId(), seedErr)
		return nil, status.Errorf(codes.Unavailable, "seed node prefetch failed: %v", seedErr)
	}
	log.Printf("[prefetch] seed node=%s warmed successfully", seed.GetNodeId())

	// 8. Warm remaining nodes concurrently (force_p2p=true)
	p2pTimeout := time.Until(deadline)
	maxP2PTimeout := 2*s.heartbeatInterval + 30*time.Second
	if p2pTimeout <= 0 || p2pTimeout > maxP2PTimeout {
		p2pTimeout = maxP2PTimeout
	}
	restResults := s.prefetchConcurrent(ctx, rest, req.GetImage(), req.GetTag(), p2pTimeout)

	// 9. Log failures server-side only; return UNAVAILABLE only if all p2p nodes failed
	failCount := 0
	for nodeID, err := range restResults {
		if err != nil {
			failCount++
			log.Printf("[prefetch] p2p node=%s failed: %v", nodeID, err)
		} else {
			log.Printf("[prefetch] p2p node=%s warmed successfully", nodeID)
		}
	}
	if len(rest) > 0 && failCount == len(rest) {
		return nil, status.Errorf(codes.Unavailable, "all %d p2p nodes failed to prefetch image", len(rest))
	}
	return &afsproxypb.PrefetchImageResponse{}, nil
}

// filterByAvailSpace filters instances that have sufficient available cache space.
// avail = CacheMaxBytes - sum(Layers[i].AfsSize)
func filterByAvailSpace(instances []*afsproxypb.LayerstoreInstance, threshold int64) []*afsproxypb.LayerstoreInstance {
	out := make([]*afsproxypb.LayerstoreInstance, 0, len(instances))
	for _, inst := range instances {
		var used int64
		for _, l := range inst.GetLayers() {
			used += l.GetAfsSize()
		}
		avail := inst.GetCacheMaxBytes() - used
		if avail >= threshold {
			out = append(out, inst)
		}
	}
	return out
}

// topNByNodeID sorts instances by NodeId lexicographically and returns the first n.
func topNByNodeID(instances []*afsproxypb.LayerstoreInstance, n int) []*afsproxypb.LayerstoreInstance {
	sorted := append([]*afsproxypb.LayerstoreInstance(nil), instances...)
	sort.Slice(sorted, func(i, j int) bool {
		return sorted[i].GetNodeId() < sorted[j].GetNodeId()
	})
	if n > 0 && len(sorted) > n {
		sorted = sorted[:n]
	}
	return sorted
}

// selectSeed picks the seed node: prefers localNodeID, then node with most available space,
// then most recently seen node. Returns (seed, rest).
func selectSeed(candidates []*afsproxypb.LayerstoreInstance, localNodeID string, hbInterval time.Duration) (*afsproxypb.LayerstoreInstance, []*afsproxypb.LayerstoreInstance) {
	if len(candidates) == 0 {
		return nil, nil
	}
	if len(candidates) == 1 {
		return candidates[0], nil
	}

	// Try to find local node
	for i, inst := range candidates {
		if inst.GetNodeId() == localNodeID {
			rest := append(append([]*afsproxypb.LayerstoreInstance(nil), candidates[:i]...), candidates[i+1:]...)
			return inst, rest
		}
	}

	// Pick node with most available space; tie-break by most recently seen
	now := time.Now().Unix()
	staleCutoff := now - int64((2*hbInterval).Seconds())
	best := 0
	var bestAvail int64 = -1
	for i, inst := range candidates {
		var used int64
		for _, l := range inst.GetLayers() {
			used += l.GetAfsSize()
		}
		avail := inst.GetCacheMaxBytes() - used
		isFresh := inst.GetLastSeenUnix() >= staleCutoff
		bestFresh := candidates[best].GetLastSeenUnix() >= staleCutoff
		if avail > bestAvail || (avail == bestAvail && isFresh && !bestFresh) {
			bestAvail = avail
			best = i
		}
	}
	rest := append(append([]*afsproxypb.LayerstoreInstance(nil), candidates[:best]...), candidates[best+1:]...)
	return candidates[best], rest
}

// fetchTotalCompressedSize queries the registry manifest to get sum of compressed layer sizes.
func (s *Service) fetchTotalCompressedSize(ctx context.Context, image, tag string) (int64, error) {
	c := registry.NewClient(nil)
	for _, auth := range s.registryAuthPairs {
		if auth.BearerToken != "" {
			if err := c.LoginWithToken(auth.Registry, auth.BearerToken); err != nil {
				return 0, fmt.Errorf("registry auth %s: %w", auth.Registry, err)
			}
		} else if auth.Username != "" {
			if err := c.Login(auth.Registry, auth.Username, auth.Password); err != nil {
				return 0, fmt.Errorf("registry auth %s: %w", auth.Registry, err)
			}
		}
	}
	layers, err := c.GetLayersForPlatform(ctx, image, tag, "linux", "amd64", "")
	if err != nil {
		return 0, err
	}
	var total int64
	for _, l := range layers {
		total += l.Size
	}
	return total, nil
}

// prefetchOneNode dials the layerstore gRPC endpoint and calls PullImage.
func (s *Service) prefetchOneNode(ctx context.Context, inst *afsproxypb.LayerstoreInstance, image, tag string, forceP2P bool, p2pWait time.Duration) error {
	endpoint := strings.TrimSpace(inst.GetEndpoint())
	if endpoint == "" {
		return fmt.Errorf("node %s has empty endpoint", inst.GetNodeId())
	}
	dialCtx, dialCancel := context.WithTimeout(ctx, s.dialTimeout)
	conn, err := grpc.DialContext(dialCtx, endpoint, grpc.WithTransportCredentials(insecure.NewCredentials()), grpc.WithBlock())
	dialCancel()
	if err != nil {
		return fmt.Errorf("dial %s: %w", endpoint, err)
	}
	defer conn.Close()

	pullReq := &layerstorepb.PullImageRequest{
		Image:    image,
		Tag:      tag,
		ForceP2P: forceP2P,
	}
	if forceP2P && p2pWait > 0 {
		pullReq.P2PWaitTimeout = durationpb.New(p2pWait)
	}
	client := layerstorepb.NewLayerStoreClient(conn)
	_, err = client.PullImage(ctx, pullReq)
	return err
}

// prefetchConcurrent warms multiple nodes concurrently and returns a map of nodeID -> error.
func (s *Service) prefetchConcurrent(ctx context.Context, nodes []*afsproxypb.LayerstoreInstance, image, tag string, p2pWait time.Duration) map[string]error {
	if len(nodes) == 0 {
		return nil
	}
	type result struct {
		nodeID string
		err    error
	}
	ch := make(chan result, len(nodes))
	var wg sync.WaitGroup
	for _, node := range nodes {
		node := node
		wg.Add(1)
		go func() {
			defer wg.Done()
			log.Printf("[prefetch] warming p2p node=%s image=%s tag=%s", node.GetNodeId(), image, tag)
			err := s.prefetchOneNode(ctx, node, image, tag, true, p2pWait)
			if err != nil {
				log.Printf("[prefetch] p2p node=%s failed: %v", node.GetNodeId(), err)
			} else {
				log.Printf("[prefetch] p2p node=%s warmed successfully", node.GetNodeId())
			}
			ch <- result{nodeID: node.GetNodeId(), err: err}
		}()
	}
	wg.Wait()
	close(ch)
	out := make(map[string]error, len(nodes))
	for r := range ch {
		out[r.nodeID] = r.err
	}
	return out
}
