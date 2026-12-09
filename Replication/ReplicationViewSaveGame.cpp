#include "StdAfx.h"
#include "ReplicationViewSaveGame.h"

#include <limits>
#include <utility>

#include "Network.h"
#include "Replication/CET_ReplicationView.h"
#include "Gateway/ConnectionIdManager.h"
#include "Replication/ContextEstablisher.h"
#include "Replication/IReplicationModel.h"
#include "Replication/ReplicatedEntity.h"
#include "Replication/ReplicationLayer.h"
#include "Serialized/SerializedEntityLayout.h"

namespace
{
	const unsigned int g_saveGameReplicatedViewEvents[eCVS_NUM_STATES] =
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

CReplicationViewSaveGame* CReplicationViewSaveGame::s_replicationViewSaveGameInstance = nullptr;

CReplicationViewSaveGame::CReplicationViewSaveGame(IReplicationModel* pReplicationModel)
	: CReplicationView(CryStringT<char>("SaveGame"), pReplicationModel, CConnectionIdManager::Get().Allocate())
{
	s_replicationViewSaveGameInstance = this;
	const char* pszSessionGuid = gEnv->pSystem->GetLocalSession();
	m_pEstablisher = std::make_unique<CContextEstablisher>(CryStringT<char>(m_name), pszSessionGuid);
	AddViewChangeStates(m_pEstablisher.get(), this);
}

std::shared_ptr<CReplicationViewSaveGame> CReplicationViewSaveGame::Create(IReplicationModel* pReplicationModel)
{
	std::shared_ptr<CReplicationViewSaveGame> pView(new CReplicationViewSaveGame(pReplicationModel), &CReplicationView::ReplicationViewDeleter);
	pReplicationModel->ChangeSubscription(pView, pView->GetReplicationViewEvents(pView->GetLocalState()));
	return pView;
}

CReplicationViewSaveGame* CReplicationViewSaveGame::Get()
{
	return s_replicationViewSaveGameInstance;
}

unsigned int CReplicationViewSaveGame::GetReplicationViewEvents(EContextViewState state) const
{
	CRY_ASSERT(state < eCVS_NUM_STATES);
	return g_saveGameReplicatedViewEvents[state];
}

unsigned int CReplicationViewSaveGame::GetReplicationViewEvents() const
{
	return GetReplicationViewEvents(m_localState);
}

bool CReplicationViewSaveGame::Bind(const std::vector<eastl::span<CigPODWeakPtr<const CReplicatedEntity>>, TempAllocator<eastl::span<CigPODWeakPtr<const CReplicatedEntity>>>>& batches)
{
	return true;
}

bool CReplicationViewSaveGame::BindBatchAsyncSpawnsCompleted(unsigned int batchId)
{
	return true;
}

bool CReplicationViewSaveGame::Unbind(const std::vector<eastl::span<CigPODWeakPtr<const CReplicatedEntity>>, TempAllocator<eastl::span<CigPODWeakPtr<const CReplicatedEntity>>>>& batches)
{
	return false;
}

void CReplicationViewSaveGame::Stow(CigPODWeakPtr<const CReplicatedEntity> pRootRepEnt, const eastl::span<CigPODWeakPtr<const CReplicatedEntity>>& destroyEntities, const SStowRequest& stowRequest)
{
}

void CReplicationViewSaveGame::Bury(CigPODWeakPtr<const CReplicatedEntity> pRootRepEnt, const eastl::span<CigPODWeakPtr<const CReplicatedEntity>>& destroyEntities)
{
}

void CReplicationViewSaveGame::SendChangeAuthority(const eastl::span<CigPODWeakPtr<const CReplicatedEntity>>& replicatedEntities, bool bHasAuthority)
{
}

void CReplicationViewSaveGame::SaveReplicationModel(ISaveGameSerializerHelper& helper) const
{
	CNetwork* pNetwork = CNetwork::Get();
	pNetwork->SetIsSavingReplicationLayer(true);
	static const cig::static_function_name fn(__FUNCSIG__);
	pNetwork->GetGlobalLock().RLock(fn, "", true);

	gEnv->pGame->GetISaveManager()->UpdateSlotDataDuringReplicationSave();

	const CigPODWeakPtr<const CReplicatedEntity> pRootReplicatedEntity = m_pReplicationModel->ExternalGetRootReplicatedEntity();
	helper.BeginSaveGroup(cig::static_string("ReplicationModel"), 0);
	SaveReplicationModelRecursively(helper, pRootReplicatedEntity);
	helper.EndGroup();

	pNetwork->SetIsSavingReplicationLayer(false);
	pNetwork->GetGlobalLock().RUnlock();
}

void CReplicationViewSaveGame::SaveReplicationModelRecursively(ISaveGameSerializerHelper& helper, CigPODWeakPtr<const CReplicatedEntity> pRepEnt) const
{
	if (!pRepEnt.IsValid())
	{
		return;
	}

	const eastl::vector<CigPODWeakPtr<CReplicatedEntity>>& children = pRepEnt->GetChildEntities();

	helper.BeginSaveGroup(cig::static_string("Entity"), static_cast<TSaveGameChildrenCount>(children.size()));
	SaveReplicatedEntityData(helper, pRepEnt);

	for (const CigPODWeakPtr<CReplicatedEntity>& pChild : children)
	{
		SaveReplicationModelRecursively(helper, pChild);
	}

	helper.EndGroup();
}

void CReplicationViewSaveGame::SaveReplicatedEntityData(ISaveGameSerializerHelper& helper, CigPODWeakPtr<const CReplicatedEntity> pRepEnt) const
{
	const EntityId entityId = pRepEnt->GetEntityId();
	helper.SetAttribute(cig::static_string("Id"), entityId);

	const unsigned int entityClassCRC = pRepEnt->GetEntityClassCRC();
	helper.SetAttribute(cig::static_string("entityClass"), entityClassCRC);

	const std::vector<SNetworkBindParams::SComponentInfo>& components = pRepEnt->GetComponentInfos();
	CRY_ASSERT_MESSAGE(components.size() < std::numeric_limits<TSaveGameChildrenCount>::max(), "Number of components is higher than max");

	helper.BeginSaveGroup(cig::static_string("Components"), static_cast<TSaveGameChildrenCount>(components.size()));
	for (const SNetworkBindParams::SComponentInfo& comp : components)
	{
		helper.BeginSaveGroup(cig::static_string("Component"), 0);
		helper.SetAttribute(cig::static_string("Hash"), comp.m_hash);
		helper.SetAttribute(cig::static_string("ServerOnly"), comp.m_bServerOnly);
		helper.EndGroup();
	}
	helper.EndGroup();

	const unsigned int flags = static_cast<unsigned int>(pRepEnt->GetFlags());
	helper.SetAttribute(cig::static_string("flags"), flags);

	const Quat_tpl<double>& orientation = pRepEnt->GetTransform().q;
	helper.SetAttribute(cig::static_string("orientation"), orientation);

	const Vec3_tpl<double>& pos = pRepEnt->GetTransform().t;
	helper.SetAttribute(cig::static_string("pos"), pos);

	const double scale = pRepEnt->GetTransform().s;
	helper.SetAttribute(cig::static_string("scale"), scale);

	const EntityId parentId = pRepEnt->GetParentEntityId();
	helper.SetAttribute(cig::static_string("parentId"), parentId);

	const unsigned int parentAttachId = pRepEnt->GetParentAttachmentId();
	helper.SetAttribute(cig::static_string("parentAttachId"), parentAttachId);

	const bool isStreamingGroupRoot = pRepEnt->IsStreamingGroupRoot();
	helper.SetAttribute(cig::static_string("isStreamingGroupRoot"), isStreamingGroupRoot);

	const double streamingGroupRadius = pRepEnt->GetStreamingGroupRadius();
	helper.SetAttribute(cig::static_string("streamingGroupRadius"), streamingGroupRadius);

	const std::vector<unsigned int>& replicatedTags = pRepEnt->GetReplicatedTags();
	CRY_ASSERT_MESSAGE(replicatedTags.size() < std::numeric_limits<TSaveGameChildrenCount>::max(), "Number of tags is higher than max");

	helper.BeginSaveGroup(cig::static_string("ReplicatedTags"), static_cast<TSaveGameChildrenCount>(replicatedTags.size()));
	for (const unsigned int tagHash : replicatedTags)
	{
		helper.BeginSaveGroup(cig::static_string("Tag"), 0);
		helper.SetAttribute(cig::static_string("hash"), tagHash);
		helper.EndGroup();
	}
	helper.EndGroup();

	const CSerializedEntityLayout& layout = pRepEnt->GetLayout();
	const uint16_t varCount = layout.GetNumVariables();
	TSaveGameChildrenCount activeVarCount = 0;
	for (uint16_t i = 0; i < varCount; ++i)
	{
		if (layout.GetVariable(i).m_size > 0)
		{
			++activeVarCount;
		}
	}

	helper.BeginSaveGroup(cig::static_string("Variables"), activeVarCount);
	for (uint16_t i = 0; i < varCount; ++i)
	{
		const CSerializedEntityLayout::SVariable& var = layout.GetVariable(i);
		if (var.m_size > 0)
		{
			helper.BeginSaveGroup(cig::static_string("Variable"), 0);
			helper.SetAttribute(cig::static_string("Name"), var.m_name);
			helper.SetAttribute(cig::static_string("Type"), var.m_type);
			helper.SetAttribute(cig::static_string("FilterFlags"), static_cast<uint16_t>(var.m_filterFlags));
			helper.SetBufferAttribute(cig::static_string("Buffer"), var.GetDataPtr(), var.m_size);
			helper.EndGroup();
		}
	}
	helper.EndGroup();
}

void CReplicationViewSaveGame::LoadReplicationModel(CReplicationLayer& layer, ISaveGameSerializerHelper& helper)
{
	std::vector<SNetworkBindParams, TempAllocator<SNetworkBindParams>> bindParamsList;
	TSaveGameChildrenCount numRootChildren = 0;
	helper.BeginLoadGroup(cig::static_string("ReplicationModel"), numRootChildren);
	if (numRootChildren > 0)
	{
		LoadBindParamsFromSerializer(bindParamsList, helper);
	}
	helper.EndGroup();

	if (!bindParamsList.empty())
	{
		layer.Create(eastl::span<SNetworkBindParams>(bindParamsList.data(), bindParamsList.size()));
	}
}

void CReplicationViewSaveGame::LoadBindParamsFromSerializer(std::vector<SNetworkBindParams, TempAllocator<SNetworkBindParams>>& bindParamsList, ISaveGameSerializerHelper& helper)
{
	const TSaveGameChildrenCount numEntityChildren = helper.BeginLoadNextChild();

	SNetworkBindParams params;
	helper.GetAttribute(cig::static_string("Id"), params.m_entityId);
	helper.GetAttribute(cig::static_string("entityClass"), params.m_entityClassCRC);

	TSaveGameChildrenCount numComponents = 0;
	helper.BeginLoadGroup(cig::static_string("Components"), numComponents);
	params.m_components.reserve(numComponents);
	for (TSaveGameChildrenCount i = 0; i < numComponents; ++i)
	{
		helper.BeginLoadNextChild();
		SNetworkBindParams::SComponentInfo comp;
		helper.GetAttribute(cig::static_string("Hash"), comp.m_hash);
		helper.GetAttribute(cig::static_string("ServerOnly"), comp.m_bServerOnly);
		params.m_components.push_back(comp);
		helper.EndGroup();
	}
	helper.EndGroup();

	unsigned int flags = 0;
	helper.GetAttribute(cig::static_string("flags"), flags);
	params.m_flags = static_cast<EEntityFlags>(flags);

	QuatTS_tpl<double> transform;
	helper.GetAttribute(cig::static_string("orientation"), transform.q);
	helper.GetAttribute(cig::static_string("pos"), transform.t);
	helper.GetAttribute(cig::static_string("scale"), transform.s);
	params.m_properties.m_transform.Set(transform);

	helper.GetAttribute(cig::static_string("parentId"), params.m_properties.m_parentEntityId);
	helper.GetAttribute(cig::static_string("parentAttachId"), params.m_properties.m_parentAttachmentId);

	bool isStreamingGroupRoot = false;
	helper.GetAttribute(cig::static_string("isStreamingGroupRoot"), isStreamingGroupRoot);
	params.m_properties.m_isStreamingGroupRoot = isStreamingGroupRoot;

	helper.GetAttribute(cig::static_string("streamingGroupRadius"), params.m_properties.m_streamingGroupRadius);

	TSaveGameChildrenCount numTags = 0;
	helper.BeginLoadGroup(cig::static_string("ReplicatedTags"), numTags);
	params.m_properties.m_replicatedTags.reserve(numTags);
	for (TSaveGameChildrenCount i = 0; i < numTags; ++i)
	{
		helper.BeginLoadNextChild();
		unsigned int tagHash = 0;
		helper.GetAttribute(cig::static_string("hash"), tagHash);
		params.m_properties.m_replicatedTags.push_back(tagHash);
		helper.EndGroup();
	}
	helper.EndGroup();

	TSaveGameChildrenCount numVariables = 0;
	helper.BeginLoadGroup(cig::static_string("Variables"), numVariables);
	CSerializedEntityLayout layout(numVariables, 0, 0);
	for (TSaveGameChildrenCount i = 0; i < numVariables; ++i)
	{
		helper.BeginLoadNextChild();
		unsigned int varName = 0;
		unsigned int varType = 0;
		uint16_t filterFlags = 0;
		size_t bufferSize = 0;
		helper.GetAttribute(cig::static_string("Name"), varName);
		helper.GetAttribute(cig::static_string("Type"), varType);
		helper.GetAttribute(cig::static_string("FilterFlags"), filterFlags);
		helper.GetBufferAttributeSize(cig::static_string("Buffer"), bufferSize);

		CSerializedEntityLayout::SVariable& var = layout.AddVariable(
			varName,
			varType,
			i,
			static_cast<ESerializedVariableFilterFlags>(filterFlags),
			static_cast<unsigned int>(bufferSize),
			false);

		helper.GetBufferAttributeData(cig::static_string("Buffer"), var.GetMutableDataPtr(), bufferSize);
		helper.EndGroup();
	}
	helper.EndGroup();

	params.m_layout = std::move(layout);
	bindParamsList.push_back(std::move(params));

	for (TSaveGameChildrenCount i = 0; i < numEntityChildren; ++i)
	{
		LoadBindParamsFromSerializer(bindParamsList, helper);
	}

	helper.EndGroup();
}
