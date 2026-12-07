#pragma once

#include <memory>

#include "CryNetwork/INetwork.h"
#include "CryString/CryString.h"
#include "Utils/FunctorQueue.h"
#include "Replication/ReplicationView.h"

class CReplicationModel;
struct IReplicationModel;

class alignas(64) CReplicationViewNetworkedDummy : public CReplicationView
{
	friend class CReplicationModel;

public:
	static std::shared_ptr<CReplicationViewNetworkedDummy> CreateReplicationViewNetworkedDummy();

	~CReplicationViewNetworkedDummy() override = default;

	unsigned int GetReplicationViewEvents(EContextViewState state) const override;
	unsigned int GetReplicationViewEvents() const override;
	SNetworkNodeId GetRemoteNetworkNodeId() const override;
	EHostType GetRemoteHostType() const override;
	const char* GetProcessName() const override;
	CigResult<EContextEstablisherTickResult, SDisconnectionInfo> TickEstablisher() override;
	bool Bind(const std::vector<eastl::span<CigPODWeakPtr<const CReplicatedEntity>>, TempAllocator<eastl::span<CigPODWeakPtr<const CReplicatedEntity>>>>& bindGroup) override;
	bool BindBatchAsyncSpawnsCompleted(unsigned int batchId) override;
	bool Unbind(const std::vector<eastl::span<CigPODWeakPtr<const CReplicatedEntity>>, TempAllocator<eastl::span<CigPODWeakPtr<const CReplicatedEntity>>>>& entitiesToUnbind) override;
	void Stow(CigPODWeakPtr<const CReplicatedEntity> pRootReplicatedEntity, const eastl::span<CigPODWeakPtr<const CReplicatedEntity>>& destroyEntities, const SStowRequest& stowRequest) override;
	void Bury(CigPODWeakPtr<const CReplicatedEntity> pRootReplicatedEntity, const eastl::span<CigPODWeakPtr<const CReplicatedEntity>>& destroyEntities) override;
	void SendChangeAuthority(const eastl::span<CigPODWeakPtr<const CReplicatedEntity>>& replicatedEntities, bool bHasAuthority) override;

private:
	CReplicationViewNetworkedDummy(IReplicationModel* pReplicationModel, SConnectionId connectionId, CryStringT<char>&& processName, SNetworkNodeId nodeId);

	void GetEstablishmentOrder();

	static int s_nextDummyProcessId;

	CFunctorQueue m_functorQueue;
	const CryStringT<char> m_processName;
	unsigned int m_nextBatchId = 0;
	const SNetworkNodeId m_nodeId;
};
