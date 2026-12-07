#include "StdAfx.h"
#include "SerializedNetMsgs.h"

#include "CigAssert.h"
#include "Replication/ReplicatedEntity.h"
#include "Replication/ReplicationModel.h"
#include "Serialized/SerializedBinary.h"

bool CDebugServerInfoMsg::IsReliable() const
{
	return false;
}

template <typename TSerializer>
void CDebugServerInfoMsg::Serialize(TSerializer& serializer) const
{
	CBitStream& stream = serializer.GetStream();
	stream.WriteAlignedUInt32(13);
	SSerializedMetaData<CTimeValue>::AcceptVisitor(serializer, "LastFrameTime", m_serverInfo.m_lastFrameTime);
	if (m_toHostType == EHostType::GameClient)
	{
		stream.WriteVarInt(m_serverInfo.m_shardPlayerCount);
		stream.WriteVarInt(m_serverInfo.m_serverPlayerCount);
	}
	stream.WriteAlignedUInt32(14);
}

void CDebugServerInfoMsg::WriteMessage(CSerializedStreamWriter& writer) const
{
	Serialize(writer);
}

void CShardInfoMsg::WriteMessage(CSerializedStreamWriter& writer) const
{
	CBitStream& stream = writer.GetStream();
	stream.WriteAlignedUInt32(15);
	SSerializedMetaData<CryStringT<char>>::AcceptVisitor(writer, "shardId", m_shardId);
	SSerializedMetaData<CryStringT<char>>::AcceptVisitor(writer, "shardName", m_shardName);
	stream.WriteAlignedUInt32(16);
}

bool CEntitySnapshotUpdateMsg::IsReliable() const
{
	return false;
}

void CEntitySnapshotUpdateMsg::WriteMessage(CSerializedStreamWriter& writer) const
{
	CRY_ASSERT(m_pRepEntView.IsValid());
	const CReplicatedEntityView* pView = m_pRepEntView.Get();
	const CigPODWeakPtr<const CReplicatedEntity> pWeakEntity = pView->GetEntity();
	CRY_ASSERT(pWeakEntity.IsValid());

	CBitStream& stream = writer.GetStream();
	stream.WriteAlignedUInt32(1);

	const CReplicatedEntity* pEntity = pWeakEntity.Get();
	const EntityId entityId = pEntity->GetEntityId();
	SSerializedMetaData<EntityId>::AcceptVisitor(writer, "entityId", entityId);

	stream.WriteAlignedUInt32(2);
	pEntity->WriteUpdate(
		m_toHostType,
		pView->GetDirtyFlags(),
		pView->GetDirtyVars(),
		m_parentAndTransform,
		writer);
}

void CEntitySnapshotFlushMsg::WriteMessage(CSerializedStreamWriter& writer) const
{
	CRY_ASSERT(m_pRepEntView.IsValid());
	const CReplicatedEntityView* pView = m_pRepEntView.Get();
	const CigPODWeakPtr<const CReplicatedEntity> pWeakEntity = pView->GetEntity();
	CRY_ASSERT(pWeakEntity.IsValid());

	CBitStream& stream = writer.GetStream();
	stream.WriteAlignedUInt32(8);

	const CReplicatedEntity* pEntity = pWeakEntity.Get();
	const EntityId entityId = pEntity->GetEntityId();
	SSerializedMetaData<EntityId>::AcceptVisitor(writer, "entityId", entityId);

	stream.WriteAlignedUInt32(9);
	pEntity->WriteUpdate(
		m_toHostType,
		pView->GetDirtyFlags(),
		pView->GetDirtyVars(),
		m_parentAndTransform,
		writer);
}

void CGameContextInfoMsg::WriteMessage(CSerializedStreamWriter& writer) const
{
	CBitStream& stream = writer.GetStream();
	stream.WriteAlignedUInt32(17);
	SSerializedMetaData<CryGUID>::AcceptVisitor(writer, "m_val", m_nodeId.m_val);
	SSerializedMetaData<CryStringT<char>>::AcceptVisitor(writer, "mapName", m_mapName);
	SSerializedMetaData<CryStringT<char>>::AcceptVisitor(writer, "gameRules", m_gameMode);
	stream.WriteAlignedUInt32(18);
}

template <typename TSerializer>
void CGameDataHashesMsg::Serialize(TSerializer& serializer) const
{
	CBitStream& stream = serializer.GetStream();
	stream.WriteAlignedUInt32(19);
	SerializedSerialize(serializer, "v", m_version.v);
	stream.WriteAlignedUInt32(20);
	stream.WriteAlignedUInt32(m_values.m_gameVersion);
	stream.WriteAlignedUInt32(m_values.m_classRegistryCRC);
	stream.WriteAlignedUInt32(m_values.m_componentRegistryCRC);
	stream.WriteAlignedUInt32(m_values.m_dataCoreCRC);
	stream.WriteAlignedUInt32(m_values.m_entityArchetypesCRC);
	stream.WriteAlignedUInt32(m_values.m_objectContainersCRC);
	stream.WriteAlignedUInt32(21);
}

void CGameDataHashesMsg::WriteMessage(CSerializedStreamWriter& writer) const
{
	Serialize(writer);
}

void CRemoteMethodCallFromMsg::WriteMessage(CSerializedStreamWriter& writer) const
{
	CBitStream& stream = writer.GetStream();
	stream.WriteAlignedUInt32(6);
	SSerializedMetaData<CryGUID>::AcceptVisitor(writer, "m_val", m_fromNodeId.m_val);
	SSerializedMetaData<EntityId>::AcceptVisitor(writer, "entityId", m_entityId);
	SSerializedMetaData<SRemoteMethodCall>::VisitStruct(writer, m_rmInfo);
	stream.WriteAlignedUInt32(7);
}

void CRemoteMethodResponseMsg::WriteMessage(CSerializedStreamWriter& writer) const
{
	CBitStream& stream = writer.GetStream();
	stream.WriteAlignedUInt32(22);
	SSerializedMetaData<CryGUID>::AcceptVisitor(writer, "m_val", m_toNodeId.m_val);
	SSerializedMetaData<EntityId>::AcceptVisitor(writer, "entityId", m_entityId);
	SSerializedMetaData<SRemoteMethodCall>::VisitStruct(writer, m_rmInfo);
	stream.WriteAlignedUInt32(23);
}

CRemoteMethodCallMsg::CRemoteMethodCallMsg(
	CigPODWeakPtr<const CReplicatedEntityView> pRepEntView,
	const SRemoteMethodCall& rmc)
	: CNetMsg(ENetMsgType::EntityRemoteMethod)
	, m_rmInfo(rmc)
{
	CRY_ASSERT(pRepEntView.IsValid());
	m_entityId = pRepEntView.Get()->GetEntityId();
}

void CRemoteMethodCallMsg::WriteMessage(CSerializedStreamWriter& writer) const
{
	CBitStream& stream = writer.GetStream();
	stream.WriteAlignedUInt32(24);
	SSerializedMetaData<EntityId>::AcceptVisitor(writer, "entityId", m_entityId);
	SSerializedMetaData<SRemoteMethodCall>::VisitStruct(writer, m_rmInfo);
	stream.WriteAlignedUInt32(25);
}

template <typename TSerializer>
void CEntityTeleportMsg::Serialize(TSerializer& serializer) const
{
	CBitStream& stream = serializer.GetStream();
	stream.WriteAlignedUInt32(26);
	SSerializedMetaData<CryGUID>::AcceptVisitor(serializer, "requestId", m_params->m_requestId);
	SSerializedMetaData<EntityId>::AcceptVisitor(serializer, "entityToTeleportId", m_params->m_entityToTeleportId);
	SSerializedMetaData<EntityId>::AcceptVisitor(serializer, "requestedParentId", m_params->m_requestedParentId);
	stream.WriteAlignedUInt32(m_params->m_parentAttachId);
	SSerializedMetaData<QuatTS_tpl<double>>::VisitStruct(serializer, m_params->m_parentRelativeTransform);
	stream.WriteAlignedUInt32(27);

	const uint32_t numOverrides = static_cast<uint32_t>(m_params->m_snapshotOverrides.size());
	stream.WriteVarInt(numOverrides);

	for (const std::pair<const EntityId, std::shared_ptr<CEntitySnapshotBinary>>& overridePair : m_params->m_snapshotOverrides)
	{
		stream.WriteAlignedUInt32(28);
		SSerializedMetaData<EntityId>::AcceptVisitor(serializer, "snapshotEntityId", overridePair.first);

		const CSerializedBinary& binary = overridePair.second->m_binary;
		const uint32_t numProperties = static_cast<uint32_t>(binary.GetNumProperties());
		stream.WriteVarInt(numProperties);

		for (const std::pair<const uint32_t, CSerializedBinary::SSerializedEntry>& entry : binary)
		{
			stream.WriteAlignedUInt32(29);
			stream.WriteAlignedUInt32(entry.first);
			stream.WriteAlignedUInt32(entry.second.m_typeId);
			const uint32_t entryBytes = static_cast<uint32_t>(entry.second.m_buffer.size());
			stream.WriteVarInt(entryBytes);
			if (entryBytes != 0)
			{
				stream.WriteBytes(entry.second.m_buffer.data(), entryBytes);
			}
			stream.WriteAlignedUInt32(30);
		}

		stream.WriteAlignedUInt32(31);
	}

	stream.WriteAlignedUInt32(32);
}

void CEntityTeleportMsg::WriteMessage(CSerializedStreamWriter& writer) const
{
	Serialize(writer);
}
