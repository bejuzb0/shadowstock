package main

import (
	"context"
	"flag"
	"fmt"
	"log"
	"net"
	"net/http"
	"sort"
	"strings"
	"sync"
	"time"

	"github.com/prometheus/client_golang/prometheus"
	"github.com/prometheus/client_golang/prometheus/promhttp"
	"google.golang.org/grpc"
	"google.golang.org/grpc/credentials/insecure"
	"google.golang.org/protobuf/types/known/timestamppb"

	"shadowexchange/core"
	"shadowexchange/pb"
)

// raftGrpcTransport implements core.RaftTransport by calling gRPC RaftService on each peer.
type raftGrpcTransport struct {
	clients map[string]pb.RaftServiceClient
	conns   []*grpc.ClientConn
}

func newRaftGrpcTransport(peers []string) *raftGrpcTransport {
	clients := make(map[string]pb.RaftServiceClient)
	var conns []*grpc.ClientConn
	for _, peer := range peers {
		conn, err := grpc.NewClient(peer, grpc.WithTransportCredentials(insecure.NewCredentials()))
		if err != nil {
			log.Printf("raft transport: could not dial %s: %v", peer, err)
			continue
		}
		conns = append(conns, conn)
		clients[peer] = pb.NewRaftServiceClient(conn)
	}
	return &raftGrpcTransport{clients: clients, conns: conns}
}

func (t *raftGrpcTransport) RequestVote(peerAddr string, args core.RequestVoteArgs) (core.RequestVoteReply, error) {
	client, ok := t.clients[peerAddr]
	if !ok {
		return core.RequestVoteReply{}, fmt.Errorf("unknown peer %s", peerAddr)
	}
	ctx, cancel := context.WithTimeout(context.Background(), 500*time.Millisecond)
	defer cancel()
	pbArgs := &pb.RequestVoteArgs{
		Term:        args.Term,
		CandidateId: args.CandidateID,
		LastLogIdx:  args.LastLogIdx,
		LastLogTerm: args.LastLogTerm,
	}
	pbReply, err := client.RequestVote(ctx, pbArgs)
	if err != nil {
		return core.RequestVoteReply{}, err
	}
	return core.RequestVoteReply{
		Term:        pbReply.GetTerm(),
		VoteGranted: pbReply.GetVoteGranted(),
	}, nil
}

func (t *raftGrpcTransport) AppendEntries(peerAddr string, args core.AppendEntriesArgs) (core.AppendEntriesReply, error) {
	client, ok := t.clients[peerAddr]
	if !ok {
		return core.AppendEntriesReply{}, fmt.Errorf("unknown peer %s", peerAddr)
	}
	ctx, cancel := context.WithTimeout(context.Background(), 500*time.Millisecond)
	defer cancel()
	pbEntries := make([]*pb.LogEntry, 0, len(args.Entries))
	for _, e := range args.Entries {
		pbEntries = append(pbEntries, &pb.LogEntry{Term: e.Term, Command: e.Command})
	}
	pbArgs := &pb.AppendEntriesArgs{
		Term:         args.Term,
		LeaderId:     args.LeaderID,
		PrevLogIndex: args.PrevLogIndex,
		PrevLogTerm:  args.PrevLogTerm,
		Entries:      pbEntries,
		LeaderCommit: args.LeaderCommit,
	}
	pbReply, err := client.AppendEntries(ctx, pbArgs)
	if err != nil {
		return core.AppendEntriesReply{}, err
	}
	return core.AppendEntriesReply{
		Term:    pbReply.GetTerm(),
		Success: pbReply.GetSuccess(),
	}, nil
}

// raftServiceServer adapts pb.RaftServiceServer to the core.RaftNode (RequestVote/AppendEntries).
type raftServiceServer struct {
	pb.UnimplementedRaftServiceServer
	node *core.RaftNode
}

func (s *raftServiceServer) RequestVote(ctx context.Context, req *pb.RequestVoteArgs) (*pb.RequestVoteReply, error) {
	args := core.RequestVoteArgs{
		Term:        req.GetTerm(),
		CandidateID: req.GetCandidateId(),
		LastLogIdx:  req.GetLastLogIdx(),
		LastLogTerm: req.GetLastLogTerm(),
	}
	var reply core.RequestVoteReply
	s.node.RequestVote(args, &reply)
	return &pb.RequestVoteReply{Term: reply.Term, VoteGranted: reply.VoteGranted}, nil
}

func (s *raftServiceServer) AppendEntries(ctx context.Context, req *pb.AppendEntriesArgs) (*pb.AppendEntriesReply, error) {
	entries := make([]core.LogEntry, 0, len(req.GetEntries()))
	for _, e := range req.GetEntries() {
		entries = append(entries, core.LogEntry{Term: e.GetTerm(), Command: e.GetCommand()})
	}
	args := core.AppendEntriesArgs{
		Term:         req.GetTerm(),
		LeaderID:     req.GetLeaderId(),
		PrevLogIndex: req.GetPrevLogIndex(),
		PrevLogTerm:  req.GetPrevLogTerm(),
		Entries:      entries,
		LeaderCommit: req.GetLeaderCommit(),
	}
	var reply core.AppendEntriesReply
	s.node.AppendEntries(args, &reply)
	return &pb.AppendEntriesReply{Term: reply.Term, Success: reply.Success}, nil
}

// ---------------------------------------------------------------------------
// Prometheus metrics (Phase 5.1)
// ---------------------------------------------------------------------------

var (
	// order_ingress_latency_seconds: time from PlaceOrder RPC entry to log append
	metricIngressLatency = prometheus.NewHistogram(prometheus.HistogramOpts{
		Name:    "order_ingress_latency_seconds",
		Help:    "Latency from PlaceOrder RPC ingress to Raft log append (leader only).",
		Buckets: prometheus.ExponentialBuckets(0.0001, 2, 14), // 100µs → ~800ms
	})

	// order_commit_latency_seconds: time from log append to entry committed
	metricCommitLatency = prometheus.NewHistogram(prometheus.HistogramOpts{
		Name:    "order_commit_latency_seconds",
		Help:    "Latency from Raft log append to commit index advance (ingress → match committed).",
		Buckets: prometheus.ExponentialBuckets(0.0001, 2, 14),
	})

	// orders_accepted_total / orders_rejected_total
	metricOrdersAccepted = prometheus.NewCounter(prometheus.CounterOpts{
		Name: "orders_accepted_total",
		Help: "Total orders accepted by the leader.",
	})
	metricOrdersRejected = prometheus.NewCounter(prometheus.CounterOpts{
		Name: "orders_rejected_total",
		Help: "Total orders rejected (not leader or Raft error).",
	})

	// trades_executed_total
	metricTradesExecuted = prometheus.NewCounter(prometheus.CounterOpts{
		Name: "trades_executed_total",
		Help: "Total trades executed across all symbols.",
	})
)

func initMetrics() {
	prometheus.MustRegister(
		metricIngressLatency,
		metricCommitLatency,
		metricOrdersAccepted,
		metricOrdersRejected,
		metricTradesExecuted,
	)
}

// ---------------------------------------------------------------------------
// Exchange server
// ---------------------------------------------------------------------------

type exchangeServer struct {
	pb.UnimplementedExchangeServiceServer
	node       *core.RaftNode
	books      map[string]*core.LimitOrderBook
	booksMu    sync.RWMutex
	tradeLog   []*pb.Trade
	tradeLogMu sync.RWMutex

	// Phase 5.1: ingress timestamps for commit-latency measurement
	// key = Raft log index (1-based) returned by SubmitOrder
	ingressTimes   map[uint64]time.Time
	ingressTimesMu sync.Mutex
}

// PlaceOrder allows a client to place an order (leader only; followers return LeaderHint).
func (s *exchangeServer) PlaceOrder(ctx context.Context, req *pb.OrderRequest) (*pb.OrderResponse, error) {
	ingressAt := time.Now() // Phase 5.1: record ingress time

	if s.node.GetState() != core.Leader {
		metricOrdersRejected.Inc()
		leaderAddr := s.node.GetLeaderAddress()
		return &pb.OrderResponse{
			Accepted:     false,
			ErrorMessage: "Not the leader",
			LeaderHint:   leaderAddr,
		}, nil
	}

	idx, _, ok := s.node.SubmitOrder(req)
	if !ok {
		metricOrdersRejected.Inc()
		return &pb.OrderResponse{
			Accepted:     false,
			ErrorMessage: "Failed to submit to Raft layer",
		}, nil
	}

	// Phase 5.1: record ingress→log-append latency and store timestamp for commit measurement
	ingressLatency := time.Since(ingressAt)
	metricIngressLatency.Observe(ingressLatency.Seconds())
	metricOrdersAccepted.Inc()

	s.ingressTimesMu.Lock()
	s.ingressTimes[idx] = ingressAt
	s.ingressTimesMu.Unlock()

	log.Printf("LOG_APPENDED index=%d symbol=%s side=%v ingress_latency=%v", idx, req.Symbol, req.Side, ingressLatency)

	// Order is appended to Raft log; it will be applied to the book when committed.
	return &pb.OrderResponse{
		OrderId:  fmt.Sprintf("order-%s-%d", req.UserId, idx),
		Accepted: true,
	}, nil
}

func (s *exchangeServer) getOrCreateBook(symbol string) *core.LimitOrderBook {
	s.booksMu.Lock()
	if s.books[symbol] == nil {
		s.books[symbol] = core.NewLimitOrderBook(symbol)
	}
	b := s.books[symbol]
	s.booksMu.Unlock()
	return b
}

func (s *exchangeServer) appendTrade(t *core.Trade) {
	s.tradeLogMu.Lock()
	defer s.tradeLogMu.Unlock()
	s.tradeLog = append(s.tradeLog, &pb.Trade{
		TradeId:     t.ID,
		Symbol:      t.Symbol,
		BuyOrderId:  t.BuyOrderID,
		SellOrderId: t.SellOrderID,
		Quantity:    t.Quantity,
		Price:       t.Price,
		ExecutedAt:  timestamppb.New(t.ExecutedAt),
	})
}

// GetOrderBook returns a snapshot of the order book for the requested symbol.
func (s *exchangeServer) GetOrderBook(ctx context.Context, req *pb.OrderBookRequest) (*pb.OrderBookResponse, error) {
	symbol := req.Symbol
	if symbol == "" {
		symbol = "AAPL"
	}
	book := s.getOrCreateBook(symbol)
	bids, asks := book.GetSnapshot()

	bidsPb := make([]*pb.PriceLevel, 0)
	asksPb := make([]*pb.PriceLevel, 0)
	var lastPrice float64 = -1
	var lastLevel *pb.PriceLevel
	for _, b := range bids {
		if b.Price != lastPrice {
			lastLevel = &pb.PriceLevel{Price: b.Price, TotalQuantity: 0, OrderCount: 0}
			bidsPb = append(bidsPb, lastLevel)
			lastPrice = b.Price
		}
		lastLevel.TotalQuantity += b.Quantity
		lastLevel.OrderCount++
	}
	lastPrice = -1
	for _, a := range asks {
		if a.Price != lastPrice {
			lastLevel = &pb.PriceLevel{Price: a.Price, TotalQuantity: 0, OrderCount: 0}
			asksPb = append(asksPb, lastLevel)
			lastPrice = a.Price
		}
		lastLevel.TotalQuantity += a.Quantity
		lastLevel.OrderCount++
	}

	return &pb.OrderBookResponse{
		Symbol: symbol,
		Bids:   bidsPb,
		Asks:   asksPb,
	}, nil
}

// GetStateSnapshot returns full trade history and active orders for integrity audit (Phase 4).
func (s *exchangeServer) GetStateSnapshot(ctx context.Context, _ *pb.StateSnapshotRequest) (*pb.StateSnapshotResponse, error) {
	s.tradeLogMu.RLock()
	tradeHistory := make([]*pb.Trade, len(s.tradeLog))
	copy(tradeHistory, s.tradeLog)
	s.tradeLogMu.RUnlock()

	var activeOrders []*pb.Order
	s.booksMu.RLock()
	booksCopy := make(map[string]*core.LimitOrderBook, len(s.books))
	for k, v := range s.books {
		booksCopy[k] = v
	}
	s.booksMu.RUnlock()
	for _, book := range booksCopy {
		bids, asks := book.GetSnapshot()
		for _, o := range bids {
			activeOrders = append(activeOrders, coreOrderToPb(o))
		}
		for _, o := range asks {
			activeOrders = append(activeOrders, coreOrderToPb(o))
		}
	}
	sort.Slice(activeOrders, func(i, j int) bool { return activeOrders[i].OrderId < activeOrders[j].OrderId })

	return &pb.StateSnapshotResponse{
		TradeHistory: tradeHistory,
		ActiveOrders: activeOrders,
	}, nil
}

func coreOrderToPb(o *core.Order) *pb.Order {
	var createdAt *timestamppb.Timestamp
	if !o.CreatedAt.IsZero() {
		createdAt = timestamppb.New(o.CreatedAt)
	}
	return &pb.Order{
		OrderId:   o.ID,
		UserId:    o.UserID,
		Symbol:    o.Symbol,
		Side:      o.Side,
		Type:      o.Type,
		Quantity:  o.Quantity,
		Price:     o.Price,
		CreatedAt: createdAt,
		Status:    o.Status,
	}
}

// runApplyLoop applies committed Raft log entries to the order book on this node.
// Phase 5.1: also emits commit-latency metrics and structured log events.
func (s *exchangeServer) runApplyLoop() {
	ticker := time.NewTicker(5 * time.Millisecond)
	defer ticker.Stop()
	for range ticker.C {
		commitIndex := s.node.GetCommitIndex()
		lastApplied := s.node.GetLastApplied()
		for i := lastApplied + 1; i <= commitIndex; i++ {
			entry, ok := s.node.GetLogEntry(i)
			if !ok || entry.Command == nil {
				continue
			}
			req := entry.Command
			book := s.getOrCreateBook(req.Symbol)
			coreOrder := &core.Order{
				ID:       fmt.Sprintf("order-%s-%d", req.UserId, i),
				UserID:   req.UserId,
				Symbol:   req.Symbol,
				Side:     req.Side,
				Type:     req.Type,
				Quantity: req.Quantity,
				Price:    req.Price,
				Status:   pb.OrderStatus_PENDING,
			}
			trades := book.ProcessOrder(coreOrder)

			// Phase 5.1: emit commit-latency metric (only for leader, which has ingress timestamps)
			s.ingressTimesMu.Lock()
			if ingressAt, found := s.ingressTimes[i]; found {
				commitLatency := time.Since(ingressAt)
				metricCommitLatency.Observe(commitLatency.Seconds())
				log.Printf("LOG_COMMITTED index=%d symbol=%s commit_latency=%v", i, req.Symbol, commitLatency)
				delete(s.ingressTimes, i)
			}
			s.ingressTimesMu.Unlock()

			for j, t := range trades {
				// Deterministic ID and time so all nodes produce identical trade history for audit
				t.ID = fmt.Sprintf("tr-%d-%s-%s-%d", i, t.BuyOrderID, t.SellOrderID, j)
				t.ExecutedAt = time.Time{}
				s.appendTrade(t)
				metricTradesExecuted.Inc()
				log.Printf("TRADE_EXECUTED id=%s symbol=%s qty=%.2f price=%.2f", t.ID, t.Symbol, t.Quantity, t.Price)
			}
			s.node.SetLastApplied(i)
		}
	}
}

func main() {
	id := flag.String("id", "node1", "Node ID")
	port := flag.Int("port", 50051, "The gRPC server port")
	metricsPort := flag.Int("metrics-port", 9090, "The Prometheus /metrics HTTP port")
	peersInput := flag.String("peers", "node2,node3", "Comma-separated peer IDs")
	flag.Parse()

	initMetrics()

	peersRaw := strings.Split(*peersInput, ",")
	var peers []string
	for _, p := range peersRaw {
		if strings.TrimSpace(p) != "" {
			peers = append(peers, strings.TrimSpace(p))
		}
	}

	lis, err := net.Listen("tcp", fmt.Sprintf(":%d", *port))
	if err != nil {
		log.Fatalf("failed to listen: %v", err)
	}

	// Phase 5.1: start Prometheus /metrics HTTP endpoint
	go func() {
		mux := http.NewServeMux()
		mux.Handle("/metrics", promhttp.Handler())
		addr := fmt.Sprintf(":%d", *metricsPort)
		log.Printf("Prometheus metrics listening at %s/metrics", addr)
		if err := http.ListenAndServe(addr, mux); err != nil {
			log.Printf("metrics server error: %v", err)
		}
	}()

	transport := newRaftGrpcTransport(peers)
	raftNode := core.NewRaftNode(*id, peers, transport)
	raftNode.Start()

	books := make(map[string]*core.LimitOrderBook)
	books["AAPL"] = core.NewLimitOrderBook("AAPL")

	exServer := &exchangeServer{
		node:         raftNode,
		books:        books,
		tradeLog:     make([]*pb.Trade, 0),
		ingressTimes: make(map[uint64]time.Time),
	}
	go exServer.runApplyLoop()

	grpcServer := grpc.NewServer()
	pb.RegisterExchangeServiceServer(grpcServer, exServer)
	pb.RegisterRaftServiceServer(grpcServer, &raftServiceServer{node: raftNode})

	log.Printf("server listening at %v (node=%s)", lis.Addr(), *id)
	if err := grpcServer.Serve(lis); err != nil {
		log.Fatalf("failed to serve: %v", err)
	}
}
