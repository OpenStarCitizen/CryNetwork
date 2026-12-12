#pragma once

#include <array>
#include <cstddef>
#include <cstdint>
#include <memory>
#include <unordered_map>
#include <vector>
#include <CigAssert.h>
#include <CigBitSet.h>
#include <CigError.h>
#include <CryServices/IMetrics.h>
#include <INetwork.h>
#include "Replication/DGSFleet.h"
#include "Utils/NetTimer.h"

struct SDGSManagerConfig;

class CDGSManager
{
public:
	enum class EDGSPhase : uint8_t
	{
		Maintenance,
		Assignment
	};

	enum class EDGSFilter : uint8_t
	{
		ExcludeDrain,
		IncludeDrain
	};

	explicit CDGSManager(bool enableMetrics);
	void NetworkTick();
	void RegisterClaim(CDGSClaim& claim);
	void RequestClaim(CDGSClaim& claim);
	void ReleaseClaim(CDGSClaim& claim);
	void RecordReplicas(CDGSClaim& claim, const CCigBitSet<1024>& replicas);
	std::weak_ptr<IReplicationView> GetClaimView(const CDGSClaim& claim) const;
	CigOptionalErrorResult<SDisconnectionInfo> OnDGSConnected(std::shared_ptr<IReplicationView> view);
	void OnDGSDisconnected(std::shared_ptr<IReplicationView> view);
	CigOptionalErrorResult<SDisconnectionInfo> OnDGSReadyForWork(std::shared_ptr<IReplicationView> view);
	void OnDGSRetired(std::shared_ptr<IReplicationView> view);
	CigOptionalErrorResult<SDisconnectionInfo> OnDGSUnused(std::shared_ptr<IReplicationView> view);
	void OnDGSUsed(std::shared_ptr<IReplicationView> view);
	void RecvLoadBalancingScore(const SConnectionId& connectionId, float streamingBias, const SLoadCostReport& report);
	void BeginAssignment();
	void EndAssignment();
	void AssertPhase(EDGSPhase phase) const { CRY_ASSERT(m_phase == phase); }
	std::weak_ptr<IReplicationView> GetBestDGS(const CCigBitSet<1024>& connections, EDGSFilter filter) const;

private:
	friend class CDGSAssignmentManager;
	uint16_t GetIndexForConnection(unsigned int connection) const;
	uint16_t GetIndexForView(const std::shared_ptr<IReplicationView>& view) const;
	void Remove(uint16_t index);
	void TransitionDGSToState(uint16_t index, EDGSState state);
	void TransitionToUnused(uint16_t index);
	size_t ShrinkUnusedToLimit(size_t limit, bool timeout);
	void FulfillClaims();
	void BindClaim(CDGSClaim& claim, uint16_t index);
	std::weak_ptr<IReplicationView> GetBestDGSInternal(float reserved, float streaming);
	void SetStreamingBias(uint16_t index, float streamingBias);
	void UpdateScalingProposal();
	void RegisterLabelMetrics(const SDGSLabel& label);
	void UpdateMetrics() const;

	const SDGSManagerConfig& m_config;
	CDGSFleet m_fleet;
	std::unordered_map<unsigned int, uint16_t> m_connections;
	std::vector<uint16_t> m_free;
	EDGSPhase m_phase = EDGSPhase::Maintenance;
	using StateGauge = std::shared_ptr<Metrics::IVariableMetric<Metrics::IGauge>>;
	using LabelGauges = std::array<StateGauge, 16>;
	bool m_enableMetrics;
	std::vector<LabelGauges> m_stateGauges;
	CNetTimer m_unusedTimer;
	CNetTimer m_retiringTimer;
	uint64_t m_timerScheduledCount = 0;
	size_t m_previousUnused = 0;
};
