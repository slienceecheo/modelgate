<script setup lang="ts">
import { ref } from 'vue'
import { useRoute } from 'vue-router'
import { getToken, setToken } from './api'

const route = useRoute()
const token = ref(getToken())
const saved = ref(false)

function saveToken() {
  setToken(token.value.trim())
  saved.value = true
  setTimeout(() => (saved.value = false), 1500)
}
</script>

<template>
  <el-container class="shell">
    <el-aside width="210px" class="side">
      <div class="brand">ModelGate</div>
      <el-menu :default-active="route.path" router>
        <el-menu-item v-for="item in $router.options.routes.filter(r => r.meta?.title)" :key="item.path"
                      :index="item.path">
          <span>{{ item.meta!.title }}</span>
        </el-menu-item>
      </el-menu>
    </el-aside>

    <el-container>
      <el-header class="bar">
        <div class="title">{{ route.meta.title ?? '' }}</div>
        <div class="token">
          <el-input v-model="token" placeholder="X-Admin-Token" size="small" show-password
                    style="width: 220px" @keyup.enter="saveToken"/>
          <el-button size="small" type="primary" @click="saveToken">Use token</el-button>
          <span v-if="saved" class="ok">saved</span>
        </div>
      </el-header>

      <el-main>
        <router-view/>
      </el-main>
    </el-container>
  </el-container>
</template>

<style>
html, body, #app { height: 100%; margin: 0; }
body { font-family: "Segoe UI", "Microsoft YaHei", system-ui, sans-serif; }
.shell { height: 100%; }
.side { background: #0f1720; color: #d8dee6; }
.brand { padding: 18px 20px 10px; font-size: 17px; font-weight: 700; letter-spacing: 1px; color: #fff; }
.side .el-menu { background: transparent; border-right: none; }
.side .el-menu-item { color: #b9c3cf; }
.side .el-menu-item.is-active { background: #1b2733; color: #fff; }
.bar {
  display: flex; align-items: center; justify-content: space-between;
  border-bottom: 1px solid #e4e8ee; background: #fff;
}
.bar .title { font-size: 15px; font-weight: 600; color: #1f2937; }
.token { display: flex; align-items: center; gap: 8px; }
.ok { color: #16a34a; font-size: 12px; }
</style>
