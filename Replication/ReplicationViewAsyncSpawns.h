#pragma once

#include <cstdint>
#include <memory>
#include <unordered_map>
#include <vector>
#include <EASTL/allocator.h>
#include <EASTL/functional.h>
#include <EASTL/span.h>

#include <CryCore/Containers/phmap_adapter.h>
#include <CryCore/Memory/CigPODWeakPtr.h>
#include <CryCore/Memory/TempAllocator.h>
#include <CryCore/String/CryString.h>

#include "Replication/ReplicationDefs.h"
#include "Replication/ReplicationView.h"

class CReplicatedEntityView;
struct IReplicationModel;

class CReplicationViewAsyncSpawns : public CReplicationView
{
public:
	struct SUnbindBatch
	{
		std::vector<CigPODWeakPtr<CReplicatedEntityView>> m_viewEntitiesToUnbind;
		std::vector<CigPODWeakPtr<const CReplicatedEntity>> m_modelEntitiesToUnbind;
	};

	struct SAuthorityBatch
	{
		std::vector<CigPODWeakPtr<const CReplicatedEntity>> m_modelEntitiesToChangeAuthority;
		bool m_shouldHaveAuthority;
	};

	virtual unsigned int GetReplicationViewEvents(EContextViewState state) const override;
	virtual unsigned int GetReplicationViewEvents() const override;
	virtual void OnEntityAuthorityEstablished(CigPODWeakPtr<const CReplicatedEntity> pRepEnt) override;
	virtual bool Bind(const std::vector<eastl::span<CigPODWeakPtr<const CReplicatedEntity>>, TempAllocator<eastl::span<CigPODWeakPtr<const CReplicatedEntity>>>>& batches) override;
	virtual bool Unbind(const std::vector<eastl::span<CigPODWeakPtr<const CReplicatedEntity>>, TempAllocator<eastl::span<CigPODWeakPtr<const CReplicatedEntity>>>>& batches) override;
	virtual bool BindBatchAsyncSpawnsCompleted(unsigned int batchId) override;

protected:
	CReplicationViewAsyncSpawns(CryStringT<char>&& name, IReplicationModel* pReplicationModel, SConnectionId connectionId);
	virtual ~CReplicationViewAsyncSpawns() override = default;

	virtual void ClearAllState() override;
	virtual CigOptionalErrorResult<SDisconnectionInfo> SendPostSpawnSnapshots(const std::shared_ptr<SBindBatchData>& pBatchData);

	CigOptionalErrorResult<SDisconnectionInfo> WriteMessages();

	static bool ShouldBlockBindBatch(const CReplicatedEntityView& repEntView);

	unsigned int m_nextBatchId;
	unsigned int m_nextAuthorityBatchId;

	struct
	{
		std::unordered_map<unsigned int, std::shared_ptr<SBindBatchData>> m_waitAsyncSpawns;
		std::unordered_map<unsigned int, std::shared_ptr<SBindBatchData>> m_deferPostSpawnSnapshot;
		std::vector<std::shared_ptr<SBindBatchData>> m_sendPostSpawnSnapshot;
	} m_sendingBindBatches;

	struct
	{
		std::unordered_map<unsigned int, std::shared_ptr<SBindBatchData>> m_receiving;
		std::unordered_map<unsigned int, std::shared_ptr<SBindBatchData>> m_waitAsyncSpawns;
		std::unordered_map<unsigned int, std::shared_ptr<SBindBatchData>> m_deferPostSpawnSnapshot;
	} m_receivingBindBatches;

	std::unordered_map<unsigned int, SUnbindBatch> m_receivingUnbindBatches;
	std::unordered_map<unsigned int, SAuthorityBatch> m_receivingAuthorityBatches;
	cig::phmap_adapter::flat_hash_set<CigPODWeakPtr<CReplicatedEntityView>, SReplicatedEntityViewWeakPtrHash, cig::equal_to<CigPODWeakPtr<CReplicatedEntityView>>, eastl::allocator> m_repEntViewsHoldingTokens;
};
