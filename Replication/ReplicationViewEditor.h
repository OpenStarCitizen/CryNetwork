#pragma once

#include <vector>
#include <EASTL/span.h>

#include <CryCore/Memory/CigPODWeakPtr.h>
#include <CryCore/Memory/TempAllocator.h>

#include "Replication/ReplicationView.h"

struct IReplicationModel;

class CReplicationViewEditor : public CReplicationView
{
public:
	explicit CReplicationViewEditor(IReplicationModel* pReplicationModel);
	virtual ~CReplicationViewEditor() override = default;

	virtual unsigned int GetReplicationViewEvents() const override;
	virtual unsigned int GetReplicationViewEvents(EContextViewState state) const override;
	virtual bool Bind(const std::vector<eastl::span<CigPODWeakPtr<const CReplicatedEntity>>, TempAllocator<eastl::span<CigPODWeakPtr<const CReplicatedEntity>>>>& batches) override;
	virtual bool BindBatchAsyncSpawnsCompleted(unsigned int batchId) override;
	virtual bool Unbind(const std::vector<eastl::span<CigPODWeakPtr<const CReplicatedEntity>>, TempAllocator<eastl::span<CigPODWeakPtr<const CReplicatedEntity>>>>& batches) override;
	virtual void Stow(CigPODWeakPtr<const CReplicatedEntity> pRootRepEnt, const eastl::span<CigPODWeakPtr<const CReplicatedEntity>>& destroyEntities, const SStowRequest& stowRequest) override;
	virtual void Bury(CigPODWeakPtr<const CReplicatedEntity> pRootRepEnt, const eastl::span<CigPODWeakPtr<const CReplicatedEntity>>& destroyEntities) override;
	virtual void SendChangeAuthority(const eastl::span<CigPODWeakPtr<const CReplicatedEntity>>& entities, bool bHasAuthority) override;
};
