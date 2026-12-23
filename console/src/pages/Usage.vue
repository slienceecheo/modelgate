<script setup lang="ts">
import { onMounted, ref } from 'vue'
import { ElMessage } from 'element-plus'
import { api } from '../api'

interface Price {
  model: string
  inputPerMtok: string
  outputPerMtok: string
  currency: string
}

interface Version {
  version: number
  description: string | null
  createdBy: string | null
  createdAt: string | null
  current: boolean
}

const prices = ref<Price[]>([])
const versions = ref<Version[]>([])
const applied = ref<number>(0)
const latest = ref<number>(0)
const error = ref('')
const draft = ref({ model: '', inputPerMtok: '0', outputPerMtok: '0', currency: 'USD' })

async function load() {
  try {
    prices.value = await api.get<Price[]>('/pricing')
    versions.value = await api.get<{ versions: Version[] }>('/versions').then(r => r.versions)
    const version = await api.get<{ version: number; latestInDatabase: number }>('/applied-version')
    applied.value = version.version
    latest.value = version.latestInDatabase
    error.value = ''
  } catch (e) {
    error.value = e instanceof Error ? e.message : String(e)
  }
}

async function savePrice() {
  if (!draft.value.model) {
    ElMessage.warning('model is required')
    return
  }
  try {
    await api.put(`/pricing/${encodeURIComponent(draft.value.model)}`, {
      inputPerMtok: Number(draft.value.inputPerMtok),
      outputPerMtok: Number(draft.value.outputPerMtok),
      currency: draft.value.currency
    })
    draft.value = { model: '', inputPerMtok: '0', outputPerMtok: '0', currency: 'USD' }
    await load()
  } catch (e) {
    ElMessage.error(e instanceof Error ? e.message : String(e))
  }
}

async function rollback(version: number) {
  try {
    await api.post(`/versions/${version}/rollback`)
    await load()
  } catch (e) {
    ElMessage.error(e instanceof Error ? e.message : String(e))
  }
}

onMounted(load)
</script>

<template>
  <div>
    <el-alert v-if="error" :title="error" type="error" :closable="false"/>

    <el-card shadow="never" header="Prices (per million tokens)" style="margin-bottom: 12px">
      <el-form inline>
        <el-form-item label="Model">
          <el-input v-model="draft.model" placeholder="gpt-4o-mini" style="width: 180px"/>
        </el-form-item>
        <el-form-item label="Input $/Mtok">
          <el-input v-model="draft.inputPerMtok" style="width: 110px"/>
        </el-form-item>
        <el-form-item label="Output $/Mtok">
          <el-input v-model="draft.outputPerMtok" style="width: 110px"/>
        </el-form-item>
        <el-form-item label="Currency">
          <el-input v-model="draft.currency" style="width: 80px"/>
        </el-form-item>
        <el-form-item>
          <el-button type="primary" @click="savePrice">Save price</el-button>
        </el-form-item>
      </el-form>

      <el-table :data="prices" border size="small">
        <el-table-column prop="model" label="Model"/>
        <el-table-column prop="inputPerMtok" label="Input / Mtok" width="140"/>
        <el-table-column prop="outputPerMtok" label="Output / Mtok" width="140"/>
        <el-table-column prop="currency" label="Currency" width="100"/>
      </el-table>
      <p class="hint">
        The price table is cached in memory and refreshed on every write; editing the database by hand does not
        take effect until the next admin write or a restart. An unpriced model costs zero.
      </p>
    </el-card>

    <el-card shadow="never" header="Config versions">
      <p class="hint" style="margin-top: 0">applied <b>{{ applied }}</b> · latest in database <b>{{ latest }}</b></p>
      <el-table :data="versions" border size="small">
        <el-table-column prop="version" label="#" width="70"/>
        <el-table-column prop="description" label="Description"/>
        <el-table-column prop="createdBy" label="By" width="160"/>
        <el-table-column prop="createdAt" label="When" width="200"/>
        <el-table-column label="Current" width="90">
          <template #default="{ row }">{{ row.current ? 'yes' : '' }}</template>
        </el-table-column>
        <el-table-column label="" width="140">
          <template #default="{ row }">
            <el-button size="small" link type="primary" :disabled="row.current"
                       @click="rollback(row.version)">Roll back</el-button>
          </template>
        </el-table-column>
      </el-table>
      <p class="hint">A rollback appends the old payload as a new version; history is never deleted.</p>
    </el-card>
  </div>
</template>

<style scoped>
.hint { margin: 8px 0 0; font-size: 12px; color: #6b7280; }
</style>
