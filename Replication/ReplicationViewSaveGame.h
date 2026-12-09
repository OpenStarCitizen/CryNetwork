#pragma once

#include <memory>
#include <vector>
#include <EASTL/span.h>

#include <CryCore/Memory/CigPODWeakPtr.h>
#include <CryCore/Memory/TempAllocator.h>

#include "Replication/ReplicationDefs.h"
#include "Replication/ReplicationView.h"

class CReplicationLayer;
struct IReplicationModel;
struct ISaveGameSerializerHelper;
struct SNetworkBindParams;

class CReplicationViewSaveGame : public CReplicationView
{
public:
	static std::shared_ptr<CReplicationViewSaveGame> Create(IReplicationModel* pReplicationModel);
	static CReplicationViewSaveGame* Get();

	virtual unsigned int GetReplicationViewEvents(EContextViewState state) const override;
	virtual unsigned int GetReplicationViewEvents() const override;
	virtual bool Bind(const std::vector<eastl::span<CigPODWeakPtr<const CReplicatedEntity>>, TempAllocator<eastl::span<CigPODWeakPtr<const CReplicatedEntity>>>>& batches) override;
	virtual bool BindBatchAsyncSpawnsCompleted(unsigned int batchId) override;
	virtual bool Unbind(const std::vector<eastl::span<CigPODWeakPtr<const CReplicatedEntity>>, TempAllocator<eastl::span<CigPODWeakPtr<const CReplicatedEntity>>>>& batches) override;
	virtual void Stow(CigPODWeakPtr<const CReplicatedEntity> pRootRepEnt, const eastl::span<CigPODWeakPtr<const CReplicatedEntity>>& destroyEntities, const SStowRequest& stowRequest) override;
	virtual void Bury(CigPODWeakPtr<const CReplicatedEntity> pRootRepEnt, const eastl::span<CigPODWeakPtr<const CReplicatedEntity>>& destroyEntities) override;
	virtual void SendChangeAuthority(const eastl::span<CigPODWeakPtr<const CReplicatedEntity>>& replicatedEntities, bool bHasAuthority) override;

	void SaveReplicationModel(ISaveGameSerializerHelper& helper) const;
	void LoadReplicationModel(CReplicationLayer& layer, ISaveGameSerializerHelper& helper);

private:
	explicit CReplicationViewSaveGame(IReplicationModel* pReplicationModel);
	virtual ~CReplicationViewSaveGame() override = default;

	void SaveReplicationModelRecursively(ISaveGameSerializerHelper& helper, CigPODWeakPtr<const CReplicatedEntity> pRepEnt) const;
	void SaveReplicatedEntityData(ISaveGameSerializerHelper& helper, CigPODWeakPtr<const CReplicatedEntity> pRepEnt) const;
	void LoadBindParamsFromSerializer(std::vector<SNetworkBindParams, TempAllocator<SNetworkBindParams>>& bindParams, ISaveGameSerializerHelper& helper);

	static CReplicationViewSaveGame* s_replicationViewSaveGameInstance;
};
