#include "StdAfx.h"
#include "ICrypto.h"
#include "CryptoGCM.h"

std::unique_ptr<ICrypto> ICrypto::Create(const SEncryptionKey& key)
{
	if (cigCPUFeature_Supports_Runtime(0x20))
	{
		return std::make_unique<CCryptoGCM_HW>(key);
	}

	return std::make_unique<CCryptoGCM_SW>(key);
}
