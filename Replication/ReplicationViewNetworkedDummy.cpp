#include "StdAfx.h"
#include "Replication/ReplicationViewNetworkedDummy.h"

#include <array>
#include <utility>

#include "Network.h"
#include "Replication/CET_ReplicationModel.h"
#include "Replication/CET_ReplicationView.h"
#include "Gateway/ConnectionIdManager.h"
#include "Replication/ContextEstablisher.h"
#include "Replication/GameContextProxy.h"
#include "Replication/IReplicationModel.h"
#include "Replication/ReplicatedEntity.h"
#include "Replication/ReplicationDefs.h"
#include "Replication/ReplicationLayer.h"
#include "Replication/ReplicationModel.h"

namespace
{
	static constexpr std::array<unsigned int, 18> DUMMY_REPLICATED_VIEW_EVENTS =
	{
		0u,
		0u,
		0u,
		0u,
		0u,
		0u,
		0u,
		0u,
		0u,
		0u,
		0u,
		0u,
		0u,
		eRVE_UnstreamableBinds,
		eRVE_UnstreamableBinds,
		eRVE_UnstreamableBinds | eRVE_StreamableBinds,
		eRVE_UnstreamableBinds | eRVE_StreamableBinds,
		eRVE_UnstreamableBinds | eRVE_StreamableBinds
	};
}

int CReplicationViewNetworkedDummy::s_nextDummyProcessId = 0;

std::shared_ptr<CReplicationViewNetworkedDummy> CReplicationViewNetworkedDummy::CreateReplicationViewNetworkedDummy()
{
	CReplicationLayer* pReplicationLayer = CNetwork::Get()->GetReplicationLayer();
	if (pReplicationLayer == nullptr)
	{
		CRY_ASSERT_MESSAGE(false, "Attempting to create a dummy replication view when there is no ReplicationLayer present");
		return nullptr;
	}

	IReplicationModel* pReplicationModel = pReplicationLayer->m_pReplicationModel.get();
	SConnectionId connectionId = CConnectionIdManager::Get().Allocate();

	CryStringT<char> processName;
	processName.Format("DummyServer_%d", s_nextDummyProcessId++);

	const SNetworkNodeId nodeId(CryGUID::Create());
	const CryGUID sessionGuid = CryGUID::Create();
	const CryFixedStringT<37> sessionGuidStr = CryGUID::Destruct(sessionGuid);

	cigTrace(
		static_cast<ESeverity>(7),
		{ static_cast<ETraceTag>(220), static_cast<ETraceTag>(110), static_cast<ETraceTag>(144) },
		"Created Dummy Replication View",
		"Created a dummy replication view acting as a server processName=$$ connection={$$, $$} nodeId=$$",
		cigTraceFld_text<cigTraceFldDef_Text>(processName.c_str(), "processName"),
		cigTraceFld_ulong<cigTraceFldDef_UInt>(connectionId.m_index, "connectionId"),
		cigTraceFld_ulong<cigTraceFldDef_UInt>(connectionId.m_salt),
		cigTraceFld_text<cigTraceFldDef_Text>(CryGUID::Destruct(nodeId.m_val).c_str(), "nodeId"));

	CReplicationViewNetworkedDummy* pRawView = new CReplicationViewNetworkedDummy(
		pReplicationModel,
		std::move(connectionId),
		std::move(processName),
		nodeId);

	pRawView->m_pEstablisher = std::make_unique<CContextEstablisher>("NetworkDummyView", CryStringT<char>(sessionGuidStr.c_str()));
	pRawView->m_localState = eCVS_Initial;

	std::shared_ptr<CReplicationViewNetworkedDummy> pView(pRawView, &CReplicationView::ReplicationViewDeleter);
	pReplicationModel->ChangeSubscription(pView, DUMMY_REPLICATED_VIEW_EVENTS[static_cast<size_t>(pView->m_localState)]);
	return pView;
}

CReplicationViewNetworkedDummy::CReplicationViewNetworkedDummy(
	IReplicationModel* pReplicationModel,
	SConnectionId connectionId,
	CryStringT<char>&& processName,
	SNetworkNodeId nodeId)
	: CReplicationView(CryStringT<char>("Dummy Networked Replication View"), pReplicationModel, std::move(connectionId))
	, m_functorQueue("replicationViewNetworkedDummy.functor")
	, m_processName(std::move(processName))
	, m_nextBatchId(0)
	, m_nodeId(nodeId)
{
}

SNetworkNodeId CReplicationViewNetworkedDummy::GetRemoteNetworkNodeId() const
{
	return m_nodeId;
}

EHostType CReplicationViewNetworkedDummy::GetRemoteHostType() const
{
	return EHostType::GameServer;
}

const char* CReplicationViewNetworkedDummy::GetProcessName() const
{
	return m_processName.c_str();
}

bool CReplicationViewNetworkedDummy::Bind(
	const std::vector<eastl::span<CigPODWeakPtr<const CReplicatedEntity>>, TempAllocator<eastl::span<CigPODWeakPtr<const CReplicatedEntity>>>>& bindGroup)
{
	CIG_PROFILE_FUNCTION(PROFILE_NETWORK);

	const size_t previousStreamablesCount = m_streamablesBoundCount;
	for (const eastl::span<CigPODWeakPtr<const CReplicatedEntity>>& group : bindGroup)
	{
		for (const CigPODWeakPtr<const CReplicatedEntity>& pRepEnt : group)
		{
			if (pRepEnt.IsValid())
			{
				if (!pRepEnt.Get()->HasFlags(ENTITY_FLAG_NOT_STREAMABLE))
				{
					++m_streamablesBoundCount;
				}
			}
		}
	}

	CReplicationModel* pModel = static_cast<CReplicationModel*>(m_pReplicationModel);
	if (previousStreamablesCount == 0 && m_streamablesBoundCount != 0)
	{
		pModel->OnViewFirstBind(shared_from_this());
	}

	const unsigned int batchId = m_nextBatchId++;
	if (CGameContextProxy* pGameContextProxy = pModel->GetGameContextProxy())
	{
		pGameContextProxy->RecvBindBatchWaitingForAsyncSpawns(batchId, m_connectionId);
	}

	m_functorQueue.Push([this, batchId]()
	{
		m_pReplicationModel->RecvBindBatchEnd(batchId, m_connectionId);
	});

	return true;
}

bool CReplicationViewNetworkedDummy::BindBatchAsyncSpawnsCompleted(unsigned int batchId)
{
	return true;
}

bool CReplicationViewNetworkedDummy::Unbind(
	const std::vector<eastl::span<CigPODWeakPtr<const CReplicatedEntity>>, TempAllocator<eastl::span<CigPODWeakPtr<const CReplicatedEntity>>>>& entitiesToUnbind)
{
	if (!entitiesToUnbind.empty() && !entitiesToUnbind.front().empty())
	{
		const size_t previousStreamablesCount = m_streamablesBoundCount;
		for (const eastl::span<CigPODWeakPtr<const CReplicatedEntity>>& group : entitiesToUnbind)
		{
			for (const CigPODWeakPtr<const CReplicatedEntity>& pRepEnt : group)
			{
				if (!pRepEnt.Get()->HasFlags(ENTITY_FLAG_NOT_STREAMABLE))
				{
					if (m_streamablesBoundCount != 0)
					{
						--m_streamablesBoundCount;
					}
				}
			}
		}

		if (previousStreamablesCount != 0 && m_streamablesBoundCount == 0)
		{
			m_pReplicationModel->OnViewLastUnbind(shared_from_this());
		}
	}

	return true;
}

CigResult<EContextEstablisherTickResult, SDisconnectionInfo> CReplicationViewNetworkedDummy::TickEstablisher()
{
	if (m_bDead)
	{
		return EContextEstablisherTickResult::Done;
	}

	if (m_pEstablisher != nullptr && !m_pEstablisher->HasStarted())
	{
		GetEstablishmentOrder();
	}

	return CReplicationView::TickEstablisher();
}

unsigned int CReplicationViewNetworkedDummy::GetReplicationViewEvents() const
{
	return DUMMY_REPLICATED_VIEW_EVENTS[static_cast<size_t>(m_localState)];
}

unsigned int CReplicationViewNetworkedDummy::GetReplicationViewEvents(EContextViewState state) const
{
	return DUMMY_REPLICATED_VIEW_EVENTS[static_cast<size_t>(state)];
}

void CReplicationViewNetworkedDummy::Stow(
	CigPODWeakPtr<const CReplicatedEntity> pRootReplicatedEntity,
	const eastl::span<CigPODWeakPtr<const CReplicatedEntity>>& destroyEntities,
	const SStowRequest& stowRequest)
{
	const std::vector<eastl::span<CigPODWeakPtr<const CReplicatedEntity>>, TempAllocator<eastl::span<CigPODWeakPtr<const CReplicatedEntity>>>> entitiesToUnbind{ destroyEntities };
	Unbind(entitiesToUnbind);
}

void CReplicationViewNetworkedDummy::Bury(
	CigPODWeakPtr<const CReplicatedEntity> pRootReplicatedEntity,
	const eastl::span<CigPODWeakPtr<const CReplicatedEntity>>& destroyEntities)
{
	const std::vector<eastl::span<CigPODWeakPtr<const CReplicatedEntity>>, TempAllocator<eastl::span<CigPODWeakPtr<const CReplicatedEntity>>>> entitiesToUnbind{ destroyEntities };
	Unbind(entitiesToUnbind);
}

void CReplicationViewNetworkedDummy::SendChangeAuthority(
	const eastl::span<CigPODWeakPtr<const CReplicatedEntity>>& replicatedEntities,
	bool bHasAuthority)
{
}

void CReplicationViewNetworkedDummy::GetEstablishmentOrder()
{
	CIG_PROFILE_FUNCTION(PROFILE_NETWORK);
	CRY_ASSERT(m_localState == eCVS_Initial);
	CRY_ASSERT(m_pEstablisher);

	AddBindRootUnstreamables(m_pEstablisher.get(), eCVS_ReplicateUniverseRoot, this, false);
	AddBindSolarSystemRoot(m_pEstablisher.get(), eCVS_ReplicateSolarSystem, this, false);
	AddBindSolarSystemUnstreamables(m_pEstablisher.get(), eCVS_ReplicateUnstreamables, this, false);
	AddServerReadyForStreaming(m_pEstablisher.get(), eCVS_ReplicateStreamables, m_pReplicationModel, this);
	if (!m_pReplicationModel->IsBindCullingEnabled())
	{
		AddBindAllStreamableEntities(m_pEstablisher.get(), eCVS_ReplicateStreamables, this, false);
	}
	AddServerStartupFinished(m_pEstablisher.get(), eCVS_InGame, m_pReplicationModel, this);
	AddViewChangeStates(m_pEstablisher.get(), this);
}
