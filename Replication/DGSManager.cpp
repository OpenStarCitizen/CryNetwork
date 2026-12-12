#include "StdAfx.h"
#include "Replication/DGSManager.h"

#include <algorithm>
#include <array>
#include <atomic>
#include <cmath>
#include <deque>
#include <limits>
#include <map>
#include <memory>
#include <string>
#include <utility>
#include <EASTL/vector.h>
#include <CigTrace.h>
#include <CryNetwork/IShardSupervisorService.h>
#include <CryNetwork/LayoutChecks/IShardSupervisorService.h>
#include <CryTimeValue.h>
#include <ICigStartupConfig.h>
#include <ISystem.h>
#include <ITimer.h>
#include <StartupConfig/CigStartupConfig.h>
#include "Replication/IReplicationView.h"
#include "Replication/Structs/SDGSManagerConfig.h"

SDGSManagerConfig::SDGSManagerConfig(StartupConfig::IConfigManager* pManager)
	: StartupConfig::IConfig(pManager, "net_rl", "dgs_manager", "DGS Manager settings")
	, dgs_retrieval_retries(this, "dgs_retrieval_retries", SDGSFleetSettings{}.dgs_retrieval_retries)
	, fleet_min(this, "fleet_min", SDGSFleetSettings{}.fleet_min)
	, fleet_max(this, "fleet_max", SDGSFleetSettings{}.fleet_max)
	, unused_min(this, "unused_min", SDGSFleetSettings{}.unused_min)
	, unused_max(this, "unused_max", SDGSFleetSettings{}.unused_max)
	, unused_timeout(this, "unused_timeout", SDGSFleetSettings{}.unused_timeout)
	, restart_days(this, "restart_days", SDGSFleetSettings{}.restart_days)
	, underloaded_enter(this, "underloaded_enter", SDGSFleetSettings{}.underloaded_enter)
	, underloaded_leave(this, "underloaded_leave", SDGSFleetSettings{}.underloaded_leave)
	, full_leave(this, "full_leave", SDGSFleetSettings{}.full_leave)
	, full_enter(this, "full_enter", SDGSFleetSettings{}.full_enter)
	, overloaded_leave(this, "overloaded_leave", SDGSFleetSettings{}.overloaded_leave)
	, overloaded_enter(this, "overloaded_enter", SDGSFleetSettings{}.overloaded_enter)
	, balance_tolerance(this, "balance_tolerance", SDGSFleetSettings{}.balance_tolerance)
	, growth_delay(this, "growth_delay", SDGSFleetSettings{}.growth_delay)
	, growth_by_overflow(this, "growth_by_overflow", SDGSFleetSettings{}.growth_by_overflow)
	, unused_prefer_oldest(this, "unused_prefer_oldest", SDGSFleetSettings{}.unused_prefer_oldest)
	, claim_overload_protection_ceiling(this, "claim_overload_protection_ceiling", SDGSFleetSettings{}.claim_overload_protection_ceiling)
	, claim_overload_protection_override(this, "claim_overload_protection_override", SDGSFleetSettings{}.claim_overload_protection_override)
	, allow_claim_exclusivity(this, "allow_claim_exclusivity", SDGSFleetSettings{}.allow_claim_exclusivity)
	, fresh_dgs_mode(this, "fresh_dgs_mode", SDGSFleetSettings{}.fresh_dgs_mode)
{
}

SDGSFleetSettings SDGSManagerConfig::Read() const
{
	return {
		dgs_retrieval_retries.m_value, fleet_min.m_value, fleet_max.m_value,
		unused_min.m_value, unused_max.m_value, unused_timeout.m_value, restart_days.m_value,
		underloaded_enter.m_value, underloaded_leave.m_value, full_leave.m_value, full_enter.m_value,
		overloaded_leave.m_value, overloaded_enter.m_value, balance_tolerance.m_value,
		growth_delay.m_value, growth_by_overflow.m_value, unused_prefer_oldest.m_value,
		claim_overload_protection_ceiling.m_value, claim_overload_protection_override.m_value,
		allow_claim_exclusivity.m_value, fresh_dgs_mode.m_value
	};
}

StartupConfig::SAutoRegisterConfig<SDGSManagerConfig> g_AutoRegConfigSDGSManagerConfig;

CDGSManager::CDGSManager(bool enableMetrics)
	: m_config(gEnv->pStartupConfig->GetConfig<SDGSManagerConfig>())
	, m_enableMetrics(enableMetrics)
{
	m_fleet.settings = m_config.Read();
	RegisterLabelMetrics(m_fleet.labels.front());
	m_fleet.UpdateRequiredUnits(gEnv->pTimer->GetAsyncTime().GetSecondsAsDouble());
	cigTrace(static_cast<ESeverity>(5), { static_cast<ETraceTag>(220), static_cast<ETraceTag>(110) },
		"DGSManager Enabled", "[DGSManager] Fleet limits: [$$, $$] (unused: [$$, $$], fresh mode: $$)",
		STraceScope::GetTraceId(), m_fleet.settings.fleet_min, m_fleet.settings.fleet_max,
		m_fleet.settings.Reserve(), m_fleet.settings.unused_max, m_fleet.settings.fresh_dgs_mode);
}

void CDGSManager::NetworkTick()
{
	AssertPhase(EDGSPhase::Maintenance);
	m_fleet.settings = m_config.Read();
	m_retiringTimer.Update();
	FulfillClaims();
	m_unusedTimer.Update();
	const size_t unused = ShrinkUnusedToLimit(std::max(0, m_fleet.settings.unused_max), false);
	const size_t minimum = m_fleet.settings.Reserve();
	const CTimeValue now = gEnv->pTimer->GetAsyncTime();
	if (unused > minimum && m_previousUnused <= minimum)
	{
		const uint64_t generation = ++m_timerScheduledCount;
		m_unusedTimer.AddTimer(now + CTimeValue(m_fleet.settings.unused_timeout), [this, generation](CTimeValue)
		{
			if (generation == m_timerScheduledCount)
				ShrinkUnusedToLimit(m_fleet.settings.Reserve(), true);
		});
	}
	m_previousUnused = unused;
	m_fleet.UpdateRequiredUnits(now.GetSecondsAsDouble());
	UpdateScalingProposal();
	UpdateMetrics();
}

CigOptionalErrorResult<SDisconnectionInfo> CDGSManager::OnDGSConnected(std::shared_ptr<IReplicationView> view)
{
	AssertPhase(EDGSPhase::Maintenance);
	if (!view || view->GetRemoteHostType() != EHostType::GameServer)
		return {};
	const char* name = view->GetUnitClaimLabel();
	const size_t label = m_fleet.FindLabel(name ? name : "");
	if (!m_fleet.CanAdmit(label))
	{
		const SDGSLabel* demand = label < m_fleet.labels.size() ? &m_fleet.labels[label] : nullptr;
		return SDisconnectionInfo(30072, "[DGSManager] Surplus DGS for claim label '%s' (%u/%u)", name ? name : "",
			demand ? static_cast<unsigned int>(demand->connected) : 0u, demand ? static_cast<unsigned int>(demand->required) : 0u);
	}
	const SConnectionId& connection = view->GetConnectionId();
	CRY_ASSERT(GetIndexForConnection(connection.GetIndex()) == UINT16_MAX);
	uint16_t index;
	if (m_free.empty())
	{
		CRY_ASSERT(m_fleet.workers.size() < UINT16_MAX);
		index = static_cast<uint16_t>(m_fleet.workers.size());
		m_fleet.workers.emplace_back();
	}
	else
	{
		index = m_free.back();
		m_free.pop_back();
	}
	const CTimeValue now = gEnv->pTimer->GetAsyncTime();
	SDGSEntry& worker = m_fleet.workers[index];
	worker.view = view;
	worker.connection = connection.GetIndex();
	worker.label = label;
	TransitionDGSToState(index, EDGSState::NotReady);
	worker.startupTime = now.GetSecondsAsDouble();
	worker.lastBind = 0;
	worker.lastEmpty = 0;
	worker.empty = true;
	worker.confirmed = {};
	worker.bias.store({});
	m_connections.emplace(worker.connection, index);
	++m_fleet.labels[label].connected;
	cigTrace(static_cast<ESeverity>(5), { static_cast<ETraceTag>(220), static_cast<ETraceTag>(110) },
		"DGS Connected", "name=$$ connection={$$, $$} node_id=$$ index=$$ state=$$",
		STraceScope::GetTraceId(), view->GetProcessName(), connection.GetIndex(), connection.GetSalt(),
		view->GetRemoteNetworkNodeId().m_guid, index, static_cast<unsigned int>(worker.state.load()));
	const CTimeValue delay(m_fleet.settings.restart_days * 86400.0f);
	if (delay > CTimeValue(0LL))
	{
		const std::weak_ptr<IReplicationView> weakView = view;
		m_retiringTimer.AddTimer(now + delay, [this, weakView](CTimeValue)
		{
			if (std::shared_ptr<IReplicationView> retiring = weakView.lock())
				OnDGSRetired(retiring);
		});
	}
	return {};
}

void CDGSManager::OnDGSDisconnected(std::shared_ptr<IReplicationView> view)
{
	AssertPhase(EDGSPhase::Maintenance);
	const uint16_t index = GetIndexForView(view);
	if (index == UINT16_MAX)
		return;
	const SConnectionId& connection = view->GetConnectionId();
	cigTrace(static_cast<ESeverity>(5), { static_cast<ETraceTag>(220), static_cast<ETraceTag>(110) },
		"DGS Disconnected", "name=$$ connection={$$, $$} node_id=$$ index=$$ state=$$",
		STraceScope::GetTraceId(), view->GetProcessName(), connection.GetIndex(), connection.GetSalt(),
		view->GetRemoteNetworkNodeId().m_guid, index, static_cast<unsigned int>(m_fleet.workers[index].state.load()));
	Remove(index);
}

CigOptionalErrorResult<SDisconnectionInfo> CDGSManager::OnDGSReadyForWork(std::shared_ptr<IReplicationView> view)
{
	AssertPhase(EDGSPhase::Maintenance);
	const uint16_t index = GetIndexForView(view);
	if (index == UINT16_MAX)
		return {};
	if (m_fleet.workers[index].state != EDGSState::NotReady)
	{
		CRY_ASSERT_MESSAGE(false, "[DGSManager] DGS already reported ready for work");
		return {};
	}
	TransitionToUnused(index);
	return {};
}

void CDGSManager::OnDGSUsed(std::shared_ptr<IReplicationView> view)
{
	AssertPhase(EDGSPhase::Maintenance);
	const uint16_t index = GetIndexForView(view);
	if (index == UINT16_MAX)
		return;
	SDGSEntry& worker = m_fleet.workers[index];
	worker.empty = false;
	worker.lastBind = ++m_fleet.event;
	if (worker.state == EDGSState::Unused)
		TransitionDGSToState(index, EDGSState::Working);
}

CigOptionalErrorResult<SDisconnectionInfo> CDGSManager::OnDGSUnused(std::shared_ptr<IReplicationView> view)
{
	AssertPhase(EDGSPhase::Maintenance);
	const uint16_t index = GetIndexForView(view);
	if (index == UINT16_MAX)
		return {};
	SDGSEntry& worker = m_fleet.workers[index];
	worker.empty = true;
	if (worker.state == EDGSState::Retiring)
	{
		Remove(index);
		return SDisconnectionInfo(30075, "%s", "Retired DGS");
	}
	if (worker.state > EDGSState::Unused && worker.bias.load().reserved <= 0.0f)
		TransitionToUnused(index);
	return {};
}

void CDGSManager::OnDGSRetired(std::shared_ptr<IReplicationView> view)
{
	AssertPhase(EDGSPhase::Maintenance);
	const uint16_t index = GetIndexForView(view);
	if (index == UINT16_MAX)
		return;
	m_fleet.EvictBoundClaims(index);
	TransitionDGSToState(index, EDGSState::Retiring);
	if (m_fleet.workers[index].empty)
	{
		Remove(index);
		view->Disconnect(SDisconnectionInfo(30075, "%s", "Retired DGS"));
	}
}

size_t CDGSManager::ShrinkUnusedToLimit(size_t limit, bool timeout)
{
	size_t unused = 0;
	size_t ready = 0;
	for (const SDGSEntry& worker : m_fleet.workers)
	{
		if (worker.Ready())
			++ready;
		if (worker.state == EDGSState::Unused)
			++unused;
	}
	const size_t floor = m_fleet.settings.Floor();
	while (unused > limit && ready > floor)
	{
		const uint16_t index = m_fleet.FindUnusedWorker();
		const std::shared_ptr<IReplicationView> view = m_fleet.workers[index].view.lock();
		Remove(index);
		--unused;
		--ready;
		if (view)
		{
			if (timeout)
				view->Disconnect(SDisconnectionInfo(30073, "%s", "Unused DGS timeout"));
			else
				view->Disconnect(SDisconnectionInfo(30074, "%s", "Unused DGS over the maximum allowed amount"));
		}
	}
	return unused;
}

void CDGSManager::Remove(uint16_t index)
{
	SDGSEntry& worker = m_fleet.workers[index];
	m_fleet.EvictBoundClaims(index);
	--m_fleet.labels[worker.label].connected;
	m_connections.erase(worker.connection);
	worker.view.reset();
	TransitionDGSToState(index, EDGSState::Invalid);
	m_free.push_back(index);
}

uint16_t CDGSManager::GetIndexForConnection(unsigned int connection) const
{
	const std::unordered_map<unsigned int, uint16_t>::const_iterator it = m_connections.find(connection);
	return it == m_connections.end() ? UINT16_MAX : it->second;
}

uint16_t CDGSManager::GetIndexForView(const std::shared_ptr<IReplicationView>& view) const
{
	if (!view || view->GetRemoteHostType() != EHostType::GameServer)
		return UINT16_MAX;
	const uint16_t index = GetIndexForConnection(view->GetConnectionId().GetIndex());
	if (index != UINT16_MAX && m_fleet.workers[index].view.lock() != view)
		return UINT16_MAX;
	return index;
}

void CDGSManager::TransitionToUnused(uint16_t index)
{
	TransitionDGSToState(index, EDGSState::Unused);
	m_fleet.workers[index].lastEmpty = ++m_fleet.event;
}

void CDGSManager::TransitionDGSToState(uint16_t index, EDGSState state)
{
	AssertPhase(EDGSPhase::Maintenance);
	SDGSEntry& worker = m_fleet.workers[index];
	const EDGSState previous = worker.state.load();
	if (state == previous)
		return;
	worker.state.store(state);
	m_fleet.labels[worker.label].Transition(previous, state, worker.claims.IsExclusive());
	if (std::shared_ptr<IReplicationView> view = worker.view.lock())
	{
		const SConnectionId& connection = view->GetConnectionId();
		cigTrace(static_cast<ESeverity>(6), { static_cast<ETraceTag>(220), static_cast<ETraceTag>(110) },
			"DGS State Transition", "DGS changed state - name=$$ connection={$$, $$} node_id=$$ index=$$ oldState=$$ newState=$$",
			STraceScope::GetTraceId(), view->GetProcessName(), connection.GetIndex(), connection.GetSalt(),
			view->GetRemoteNetworkNodeId().m_guid, index, static_cast<unsigned int>(previous), static_cast<unsigned int>(state));
	}
}

void CDGSManager::RegisterClaim(CDGSClaim& claim)
{
	AssertPhase(EDGSPhase::Maintenance);
	const size_t previousCount = m_fleet.labels.size();
	m_fleet.RegisterClaim(claim);
	if (previousCount != m_fleet.labels.size())
		RegisterLabelMetrics(m_fleet.labels.back());
}

void CDGSManager::RequestClaim(CDGSClaim& claim)
{
	m_fleet.RequestClaim(claim, m_phase == EDGSPhase::Assignment);
}

void CDGSManager::RecordReplicas(CDGSClaim& claim, const CCigBitSet<1024>& replicas)
{
	AssertPhase(EDGSPhase::Assignment);
	if (!claim.TracksReplicas() || claim.GetDGSIndex() != UINT16_MAX)
		return;
	unsigned int connection = replicas.FindFirstSet(0);
	while (connection < replicas.Size())
	{
		const unsigned int word = connection / 64;
		uint64_t mask = 0;
		do
		{
			mask |= uint64_t{1} << (connection % 64);
			connection = replicas.FindFirstSet(connection + 1);
		}
		while (connection < replicas.Size() && connection / 64 == word);
		std::atomic<uint64_t>& holders = claim.m_replicaHolders[word];
		if ((holders.load() & mask) != mask)
			holders.fetch_or(mask);
	}
}

void CDGSManager::FulfillClaims()
{
	for (bool labelled : {true, false})
	{
		std::deque<CDGSClaim*>::iterator out = m_fleet.pending.begin();
		for (CDGSClaim* claim : m_fleet.pending)
		{
			if ((claim->m_label != 0) == labelled)
			{
				const uint16_t index = m_fleet.FindEntryForClaim(*claim);
				if (index != UINT16_MAX)
				{
					BindClaim(*claim, index);
					continue;
				}
				if (claim->TracksReplicas() && claim->m_replicaEpoch < m_fleet.assignmentEpoch)
				{
					claim->ClearReplicas();
					claim->m_replicaEpoch = m_fleet.assignmentEpoch;
				}
			}
			*out++ = claim;
		}
		m_fleet.pending.erase(out, m_fleet.pending.end());
	}
}

void CDGSManager::BindClaim(CDGSClaim& claim, uint16_t index)
{
	SDGSEntry& worker = m_fleet.workers[index];
	const EDGSClaimOverloadProtection protection = m_fleet.Protection(claim);
	const float reserved = protection == EDGSClaimOverloadProtection::Exclusive ? m_fleet.settings.overloaded_enter : claim.m_params.reservedBias;
	SLoadCostBias::ApplyDelta(worker.bias, reserved, 0.0f);
	worker.lastBind = ++m_fleet.event;
	claim.m_lastBoundOrReleased = worker.lastBind;
	if (protection == EDGSClaimOverloadProtection::Exclusive)
		m_fleet.labels[worker.label].ChangeExclusivity(worker.state.load(), true);
	worker.claims.Bind(claim, index, protection, reserved);
	if (worker.state == EDGSState::Unused)
		TransitionDGSToState(index, EDGSState::Working);
	TransitionDGSToState(index, m_fleet.settings.Raise(worker.state, worker.Score()));
}

void CDGSManager::ReleaseClaim(CDGSClaim& claim)
{
	AssertPhase(EDGSPhase::Maintenance);
	const uint16_t index = m_fleet.ReleaseClaim(claim);
	if (index == UINT16_MAX)
		return;
	const SDGSEntry& worker = m_fleet.workers[index];
	TransitionDGSToState(index, m_fleet.settings.Lower(worker.state, worker.Score()));
	if (worker.empty && worker.bias.load().reserved <= 0.0f)
		TransitionToUnused(index);
}

std::weak_ptr<IReplicationView> CDGSManager::GetClaimView(const CDGSClaim& claim) const
{
	const uint16_t index = claim.GetDGSIndex();
	if (index == UINT16_MAX)
		return {};
	return m_fleet.workers[index].view;
}

void CDGSManager::BeginAssignment()
{
	AssertPhase(EDGSPhase::Maintenance);
	m_phase = EDGSPhase::Assignment;
	for (const std::pair<const unsigned int, uint16_t>& connection : m_connections)
	{
		const SDGSEntry& worker = m_fleet.workers[connection.second];
		if (std::shared_ptr<IReplicationView> view = worker.view.lock())
		{
			const float bias = view->GetStreamingBias(worker.confirmed);
			if (std::abs(worker.bias.load().streaming - bias) > std::numeric_limits<float>::epsilon())
				SetStreamingBias(connection.second, bias);
		}
	}
	m_fleet.SortForAssignment();
}

void CDGSManager::EndAssignment()
{
	AssertPhase(EDGSPhase::Assignment);
	++m_fleet.assignmentEpoch;
	m_phase = EDGSPhase::Maintenance;
}

std::weak_ptr<IReplicationView> CDGSManager::GetBestDGSInternal(float reserved, float streaming)
{
	AssertPhase(EDGSPhase::Assignment);
	const uint16_t index = m_fleet.Assign({reserved, streaming}, true);
	if (index == UINT16_MAX)
		return {};
	return m_fleet.workers[index].view;
}

std::weak_ptr<IReplicationView> CDGSManager::GetBestDGS(const CCigBitSet<1024>& connections, EDGSFilter filter) const
{
	AssertPhase(EDGSPhase::Assignment);
	const SDGSEntry* best = nullptr;
	EDGSBehavior bestBehavior = EDGSBehavior::Drain;
	float bestScore = 0.0f;
	for (unsigned int connection = connections.FindFirstSet(0); connection < connections.Size(); connection = connections.FindFirstSet(connection + 1))
	{
		const uint16_t index = GetIndexForConnection(connection);
		if (index == UINT16_MAX)
			continue;
		const SDGSEntry& worker = m_fleet.workers[index];
		const EDGSBehavior behavior = worker.Behavior();
		if (worker.claims.IsExclusive() || (filter == EDGSFilter::ExcludeDrain && behavior == EDGSBehavior::Drain))
			continue;
		const float score = worker.Score();
		if (!best || behavior < bestBehavior || (behavior == bestBehavior && score < bestScore))
		{
			best = &worker;
			bestBehavior = behavior;
			bestScore = score;
		}
	}
	return best ? best->view : std::weak_ptr<IReplicationView>();
}

void CDGSManager::RecvLoadBalancingScore(const SConnectionId& connectionId, float streamingBias, const SLoadCostReport& report)
{
	AssertPhase(EDGSPhase::Maintenance);
	const uint16_t index = GetIndexForConnection(connectionId.GetIndex());
	if (index == UINT16_MAX)
		return;
	SetStreamingBias(index, streamingBias);
	SDGSEntry& worker = m_fleet.workers[index];
	const float oldScore = worker.Score();
	worker.confirmed = report;
	if (worker.state <= EDGSState::Unused)
		return;
	const float score = worker.Score();
	if (std::shared_ptr<IReplicationView> view = worker.view.lock())
	{
		cigTrace(static_cast<ESeverity>(7), { static_cast<ETraceTag>(226), static_cast<ETraceTag>(111) },
			"DGS Load Score Updated", "name=$$ connection={$$, $$} node_id=$$ index=$$ state=$$ oldScore=$$ newScore=$$ delta=$$",
			STraceScope::GetTraceId(), view->GetProcessName(), connectionId.GetIndex(), connectionId.GetSalt(),
			view->GetRemoteNetworkNodeId().m_guid, index, static_cast<unsigned int>(worker.state.load()), oldScore, score, score - oldScore);
	}
	if (score < oldScore)
		TransitionDGSToState(index, m_fleet.settings.Lower(worker.state, score));
	else if (score > oldScore)
		TransitionDGSToState(index, m_fleet.settings.Raise(worker.state, score));
}

void CDGSManager::SetStreamingBias(uint16_t index, float streamingBias)
{
	SDGSEntry& worker = m_fleet.workers[index];
	const float oldScore = worker.Score();
	SLoadCostBias::SetStreaming(worker.bias, streamingBias);
	if (std::shared_ptr<IReplicationView> view = worker.view.lock())
	{
		const SConnectionId& connection = view->GetConnectionId();
		cigTrace(static_cast<ESeverity>(7), { static_cast<ETraceTag>(226), static_cast<ETraceTag>(111) },
			"DGS Streaming Bias Set", "name=$$ connection={$$, $$} node_id=$$ index=$$ state=$$ oldScore=$$ newScore=$$ streamingBias=$$",
			STraceScope::GetTraceId(), view->GetProcessName(), connection.GetIndex(), connection.GetSalt(),
			view->GetRemoteNetworkNodeId().m_guid, index, static_cast<unsigned int>(worker.state.load()), oldScore, worker.Score(), streamingBias);
	}
}

void CDGSManager::UpdateScalingProposal()
{
	ICIGServicesInternal* internal = gEnv->pCIGServices->GetInternal();
	IShardSupervisorService* supervisor = internal ? internal->GetShardSupervisorService() : nullptr;
	if (!supervisor)
		return;
	m_fleet.shardCapacityLimited = supervisor->IsShardCapacityLimited();
	if (!m_fleet.ProposalChanged())
		return;

	eastl::vector<SUnitRequest, eastl::allocator> proposal;
	size_t total = 0;
	std::array<size_t, 8> counts{};
	for (SDGSLabel& label : m_fleet.labels)
	{
		label.published = label.required;
		for (size_t state = 0; state < counts.size(); ++state)
			counts[state] += label.Count(static_cast<EDGSState>(state));
		if (label.required == 0)
			continue;
		total += label.required;
		SUnitRequest& request = proposal.emplace_back();
		request.numUnits = static_cast<int>(label.required);
		request.scalingLabel = label.name.c_str();
	}
	supervisor->SetScalingProposal(proposal);
	cigTrace(static_cast<ESeverity>(5), { static_cast<ETraceTag>(226), static_cast<ETraceTag>(111) },
		"Updated Scaling Proposal", "requested=$$ invalid=$$ notReady=$$ unused=$$ underloaded=$$ working=$$ full=$$ overloaded=$$ retiring=$$ fleet_min=$$ unused_min=$$ unused_max=$$",
		STraceScope::GetTraceId(), total, counts[0], counts[1], counts[2], counts[3], counts[4], counts[5], counts[6], counts[7],
		m_fleet.settings.fleet_min, m_fleet.settings.unused_min, m_fleet.settings.unused_max);
}

void CDGSManager::RegisterLabelMetrics(const SDGSLabel& label)
{
	if (!m_enableMetrics)
		return;
	LabelGauges& gauges = m_stateGauges.emplace_back();
	IMetrics* metrics = gEnv->pCIGServices ? gEnv->pCIGServices->GetMetrics() : nullptr;
	if (!metrics)
		return;

	static const std::array<const char*, 8> stateNames = {
		"Invalid", "NotReady", "Unused", "Underloaded", "Working", "Full", "Overloaded", "Retiring"
	};
	for (size_t group = 0; group < label.counts.size(); ++group)
	{
		const char* exclusive = group == 0 ? "false" : "true";
		for (size_t state = 0; state < stateNames.size(); ++state)
		{
			const char* name = stateNames[state];
			std::map<std::string, std::string> tags{
				{"component", "dgs_state_entries"}, {"state", name}, {"label", label.name}, {"exclusive", exclusive}
			};
			const std::string description = std::string("Current number of DGS entries in ") + name
				+ " state for label \"" + label.name + "\" (exclusive=" + exclusive + ")";
			gauges[group * stateNames.size() + state] = metrics->CreateGauge(Metrics::Domain::load_balancing,
				Metrics::Metric::count, Metrics::Unit::none, Metrics::Suffix::current, std::move(tags), description.c_str());
		}
	}
}

void CDGSManager::UpdateMetrics() const
{
	for (size_t label = 0; label < m_stateGauges.size(); ++label)
	{
		size_t index = 0;
		for (const std::array<std::atomic<int32_t>, 8>& group : m_fleet.labels[label].counts)
		{
			for (const std::atomic<int32_t>& count : group)
			{
				const StateGauge& gauge = m_stateGauges[label][index++];
				if (gauge)
					gauge->Set(static_cast<double>(count.load()));
			}
		}
	}
}
