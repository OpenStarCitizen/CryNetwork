#pragma once

#include <cstdint>
#include <cstring>
#include <memory>

#include "NetMsgRouter.h"
#include "SerializedMsgTypes.h"
#include "CryEntitySystem/IEntity.h"
#include "CryNetwork/INetwork.h"
#include "CryString/CryString.h"
#include "CrySystem/File/IFile.h"
#include "Memory/CigPODWeakPtr.h"
#include "Serialized/BitStream.h"
#include "Serialized/SerializedStream.h"

class CReplicatedEntity;
class CReplicatedEntityView;
class CSerializedBuffer;
struct SEntityTeleportParams;
struct SParentAndTransform;

struct SDebugServerInfo
{
	CTimeValue m_lastFrameTime;
	uint32_t m_shardPlayerCount = 0;
	uint32_t m_serverPlayerCount = 0;
};

struct SGameHashValues
{
	uint32_t m_gameVersion = 0;
	uint32_t m_dataCoreCRC = 0;
	uint32_t m_classRegistryCRC = 0;
	uint32_t m_entityArchetypesCRC = 0;
	uint32_t m_componentRegistryCRC = 0;
	uint32_t m_objectContainersCRC = 0;
	CryStringT<char> m_versionIdentifier;
};

struct alignas(8) SRemoteMethodCall
{
	std::shared_ptr<CSerializedBuffer> m_pBuffer;
	uint16_t m_methodId = 0;
};

class alignas(8) CNetMsg
{
public:
	explicit CNetMsg(ENetMsgType msgTypeId)
		: m_msgTypeId(msgTypeId)
	{
	}

	virtual ~CNetMsg() = default;

	virtual bool IsReliable() const
	{
		return true;
	}

	virtual void WriteMessage(CSerializedStreamWriter& writer) const = 0;

	ENetMsgType GetMsgTypeId() const
	{
		return m_msgTypeId;
	}

protected:
	ENetMsgType m_msgTypeId;
};

template <typename TData>
class CViewNetMsg : public CNetMsg
{
public:
	explicit CViewNetMsg(ENetMsgType msgTypeId, const TData& data)
		: CNetMsg(msgTypeId)
		, m_data(data)
	{
	}

	void WriteMessage(CSerializedStreamWriter& writer) const override
	{
		if constexpr (std::is_same_v<TData, CryStringT<char>>)
		{
			SSerializedMetaData<CryStringT<char>>::AcceptVisitor(writer, "T_Data", m_data);
		}
		else
		{
			SSerializedMetaData<TData>::VisitStruct(writer, m_data);
		}
	}

	TData m_data;
};

class CDebugServerInfoMsg : public CNetMsg
{
public:
	CDebugServerInfoMsg(const SDebugServerInfo& serverInfo, EHostType toHostType)
		: CNetMsg(ENetMsgType::DebugServerInfo)
		, m_serverInfo(serverInfo)
		, m_toHostType(toHostType)
	{
	}

	bool IsReliable() const override;
	void WriteMessage(CSerializedStreamWriter& writer) const override;

private:
	template <typename TSerializer>
	void Serialize(TSerializer& serializer) const;

	SDebugServerInfo m_serverInfo;
	EHostType m_toHostType = EHostType::Invalid;
};

class CShardInfoMsg : public CNetMsg
{
public:
	CShardInfoMsg(const CryStringT<char>& shardId, const CryStringT<char>& shardName)
		: CNetMsg(ENetMsgType::ShardId)
		, m_shardId(shardId)
		, m_shardName(shardName)
	{
	}

	void WriteMessage(CSerializedStreamWriter& writer) const override;

private:
	CryStringT<char> m_shardId;
	CryStringT<char> m_shardName;
};

class CEntitySnapshotUpdateMsg : public CNetMsg
{
public:
	CEntitySnapshotUpdateMsg(
		CigPODWeakPtr<const CReplicatedEntityView> pRepEntView,
		const SParentAndTransform* parentAndTransform,
		EHostType toHostType)
		: CNetMsg(ENetMsgType::EntitySnapshotUpdate)
		, m_toHostType(toHostType)
		, m_parentAndTransform(parentAndTransform)
		, m_pRepEntView(pRepEntView)
	{
	}

	bool IsReliable() const override;
	void WriteMessage(CSerializedStreamWriter& writer) const override;

private:
	EHostType m_toHostType = EHostType::Invalid;
	const SParentAndTransform* m_parentAndTransform = nullptr;
	CigPODWeakPtr<const CReplicatedEntityView> m_pRepEntView;
};

class CEntitySnapshotFlushMsg : public CNetMsg
{
public:
	CEntitySnapshotFlushMsg(
		CigPODWeakPtr<const CReplicatedEntityView> pRepEntView,
		const SParentAndTransform* parentAndTransform,
		EHostType toHostType)
		: CNetMsg(ENetMsgType::EntitySnapshotFlush)
		, m_toHostType(toHostType)
		, m_parentAndTransform(parentAndTransform)
		, m_pRepEntView(pRepEntView)
	{
	}

	void WriteMessage(CSerializedStreamWriter& writer) const override;

private:
	EHostType m_toHostType = EHostType::Invalid;
	const SParentAndTransform* m_parentAndTransform = nullptr;
	CigPODWeakPtr<const CReplicatedEntityView> m_pRepEntView;
};

class CGameContextInfoMsg : public CNetMsg
{
public:
	CGameContextInfoMsg(
		const SNetworkNodeId& nodeId,
		const CryStringT<char>& mapName,
		const CryStringT<char>& gameMode)
		: CNetMsg(ENetMsgType::GameContextInfo)
		, m_nodeId(nodeId)
		, m_mapName(mapName)
		, m_gameMode(gameMode)
	{
	}

	void WriteMessage(CSerializedStreamWriter& writer) const override;

private:
	SNetworkNodeId m_nodeId;
	CryStringT<char> m_mapName;
	CryStringT<char> m_gameMode;
};

class CGameDataHashesMsg : public CNetMsg
{
public:
	CGameDataHashesMsg(const SFileVersion& version, const SGameHashValues& values)
		: CNetMsg(ENetMsgType::GameDataHashes)
		, m_version(version)
		, m_values(values)
	{
	}

	void WriteMessage(CSerializedStreamWriter& writer) const override;

private:
	template <typename TSerializer>
	void Serialize(TSerializer& serializer) const;

	SFileVersion m_version;
	SGameHashValues m_values;
};

class CRemoteMethodCallMsg : public CNetMsg
{
public:
	CRemoteMethodCallMsg(
		CigPODWeakPtr<const CReplicatedEntityView> pRepEntView,
		const SRemoteMethodCall& rmc);

	void WriteMessage(CSerializedStreamWriter& writer) const override;

private:
	EntityId m_entityId = INVALID_ENTITYID;
	SRemoteMethodCall m_rmInfo;
};

class CRemoteMethodResponseMsg : public CNetMsg
{
public:
	CRemoteMethodResponseMsg(
		EntityId entityId,
		const SNetworkNodeId& toNodeId,
		const SRemoteMethodCall& rmc)
		: CNetMsg(ENetMsgType::EntityRemoteMethodResponse)
		, m_entityId(entityId)
		, m_toNodeId(toNodeId)
		, m_rmInfo(rmc)
	{
	}

	void WriteMessage(CSerializedStreamWriter& writer) const override;

private:
	EntityId m_entityId = INVALID_ENTITYID;
	SNetworkNodeId m_toNodeId;
	SRemoteMethodCall m_rmInfo;
};

class CRemoteMethodCallFromMsg : public CNetMsg
{
public:
	CRemoteMethodCallFromMsg(
		EntityId entityId,
		const SRemoteMethodCall& rmc,
		const SNetworkNodeId& fromNodeId)
		: CNetMsg(ENetMsgType::EntityRemoteMethodFrom)
		, m_entityId(entityId)
		, m_rmInfo(rmc)
		, m_fromNodeId(fromNodeId)
	{
	}

	void WriteMessage(CSerializedStreamWriter& writer) const override;

private:
	EntityId m_entityId = INVALID_ENTITYID;
	SRemoteMethodCall m_rmInfo;
	SNetworkNodeId m_fromNodeId;
};

class CEntityTeleportMsg : public CNetMsg
{
public:
	explicit CEntityTeleportMsg(const SEntityTeleportParams* params)
		: CNetMsg(ENetMsgType::EntityTeleport)
		, m_params(params)
	{
	}

	void WriteMessage(CSerializedStreamWriter& writer) const override;

private:
	template <typename TSerializer>
	void Serialize(TSerializer& serializer) const;

	const SEntityTeleportParams* m_params = nullptr;
};

template <>
struct SSerializedMetaData<SRemoteMethodCall>
{
	template <typename TVisitor, typename TInstance>
	static void VisitStruct(TVisitor& visitor, TInstance& instance)
	{
		CBitStream& stream = visitor.GetStream();
		if constexpr (TVisitor::IsWriter)
		{
			stream.WriteVarInt(instance.m_methodId);
			const uint32_t payloadSize = instance.m_pBuffer != nullptr
				? static_cast<uint32_t>(instance.m_pBuffer->size())
				: 0u;
			stream.WriteVarInt(payloadSize);
			if (payloadSize != 0)
			{
				stream.WriteBytes(instance.m_pBuffer->data(), payloadSize);
			}
		}
		else
		{
			uint32_t methodId = 0;
			stream.ReadVarInt(methodId);
			instance.m_methodId = static_cast<uint16_t>(methodId);

			uint32_t payloadSize = 0;
			stream.ReadVarInt(payloadSize);
			if (instance.m_pBuffer != nullptr)
			{
				instance.m_pBuffer->resize(payloadSize);
				if (payloadSize != 0)
				{
					stream.ReadBytes(instance.m_pBuffer->data(), payloadSize);
				}
			}
		}
	}
};
