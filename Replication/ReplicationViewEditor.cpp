#include "StdAfx.h"
#include "ReplicationViewEditor.h"

#include "Replication/CET_Editor.h"
#include "Replication/CET_ReplicationView.h"
#include "Gateway/ConnectionIdManager.h"
#include "Replication/ContextEstablisher.h"
#include "Replication/IReplicationModel.h"
#include "Replication/ReplicatedEntity.h"

namespace
{
	const unsigned int g_editorReplicatedViewEvents[eCVS_NUM_STATES] =
	{
		0,
		0,
		0,
		0,
		eRVE_UnstreamableBinds,
		eRVE_UnstreamableBinds,
		eRVE_UnstreamableBinds | eRVE_StreamableBinds | eRVE_NoBindCulling,
		eRVE_UnstreamableBinds | eRVE_StreamableBinds | eRVE_NoBindCulling,
		eRVE_UnstreamableBinds | eRVE_StreamableBinds | eRVE_ViewSync | eRVE_IndependentlyStreamables | eRVE_NoBindCulling,
		eRVE_UnstreamableBinds | eRVE_StreamableBinds | eRVE_ViewSync | eRVE_IndependentlyStreamables | eRVE_NoBindCulling,
		eRVE_UnstreamableBinds | eRVE_StreamableBinds | eRVE_ViewSync | eRVE_IndependentlyStreamables | eRVE_NoBindCulling,
		eRVE_UnstreamableBinds | eRVE_StreamableBinds | eRVE_ViewSync | eRVE_IndependentlyStreamables | eRVE_NoBindCulling,
		eRVE_UnstreamableBinds | eRVE_StreamableBinds | eRVE_ViewSync | eRVE_IndependentlyStreamables | eRVE_NoBindCulling,
		eRVE_UnstreamableBinds | eRVE_StreamableBinds | eRVE_ViewSync | eRVE_IndependentlyStreamables | eRVE_NoBindCulling,
		eRVE_UnstreamableBinds | eRVE_StreamableBinds | eRVE_ViewSync | eRVE_IndependentlyStreamables | eRVE_NoBindCulling,
		eRVE_UnstreamableBinds | eRVE_StreamableBinds | eRVE_ViewSync | eRVE_IndependentlyStreamables | eRVE_NoBindCulling,
		eRVE_UnstreamableBinds | eRVE_StreamableBinds | eRVE_ViewSync | eRVE_IndependentlyStreamables | eRVE_NoBindCulling,
		0
	};
}

CReplicationViewEditor::CReplicationViewEditor(IReplicationModel* pReplicationModel)
	: CReplicationView(CryStringT<char>("Editor"), pReplicationModel, CConnectionIdManager::Get().Allocate())
{
	const char* pszSessionGuid = gEnv->pSystem->GetLocalSession();
	m_pEstablisher = std::make_unique<CContextEstablisher>(CryStringT<char>(m_name), pszSessionGuid);
	m_pEstablisher->AddTask(eCVS_Populate, new CCET_PullEditTimeBinds());
	AddViewChangeStates(m_pEstablisher.get(), this);
}

unsigned int CReplicationViewEditor::GetReplicationViewEvents() const
{
	return GetReplicationViewEvents(m_localState);
}

unsigned int CReplicationViewEditor::GetReplicationViewEvents(EContextViewState state) const
{
	CRY_ASSERT(state < eCVS_NUM_STATES);
	return g_editorReplicatedViewEvents[state];
}

bool CReplicationViewEditor::Bind(const std::vector<eastl::span<CigPODWeakPtr<const CReplicatedEntity>>, TempAllocator<eastl::span<CigPODWeakPtr<const CReplicatedEntity>>>>& batches)
{
	return true;
}

bool CReplicationViewEditor::BindBatchAsyncSpawnsCompleted(unsigned int batchId)
{
	return true;
}

bool CReplicationViewEditor::Unbind(const std::vector<eastl::span<CigPODWeakPtr<const CReplicatedEntity>>, TempAllocator<eastl::span<CigPODWeakPtr<const CReplicatedEntity>>>>& batches)
{
	return true;
}

void CReplicationViewEditor::Stow(CigPODWeakPtr<const CReplicatedEntity> pRootRepEnt, const eastl::span<CigPODWeakPtr<const CReplicatedEntity>>& destroyEntities, const SStowRequest& stowRequest)
{
}

void CReplicationViewEditor::Bury(CigPODWeakPtr<const CReplicatedEntity> pRootRepEnt, const eastl::span<CigPODWeakPtr<const CReplicatedEntity>>& destroyEntities)
{
	for (const CigPODWeakPtr<const CReplicatedEntity>& pRepEnt : destroyEntities)
	{
		const uint64_t entityIdValue = pRepEnt->GetEntityId().GetValue();
		if (entityIdValue >= 199998000000ULL && entityIdValue < 200000000000ULL)
		{
			IGameToEditorInterface* pGameToEditor = gEnv->pGame->GetGameToEditorInterface();
			pGameToEditor->OnUniqueEntityBury(pRepEnt->GetEntityClassCRC());
		}
	}
}

void CReplicationViewEditor::SendChangeAuthority(const eastl::span<CigPODWeakPtr<const CReplicatedEntity>>& entities, bool bHasAuthority)
{
}
