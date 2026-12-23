import { createRouter, createWebHashHistory } from 'vue-router'

import Overview from './pages/Overview.vue'
import Services from './pages/Services.vue'
import Routes from './pages/Routes.vue'
import RateLimits from './pages/RateLimits.vue'
import Circuits from './pages/Circuits.vue'
import ApiKeys from './pages/ApiKeys.vue'
import Calls from './pages/Calls.vue'
import Usage from './pages/Usage.vue'

// Hash history: the console is served as static files from a Spring jar with no SPA fallback, and a hash route
// needs none. A path route would 404 on refresh unless the server rewrote everything to index.html.
export const router = createRouter({
  history: createWebHashHistory(),
  routes: [
    { path: '/', redirect: '/overview' },
    { path: '/overview', component: Overview, meta: { title: 'Overview', icon: 'Odometer' } },
    { path: '/services', component: Services, meta: { title: 'Services', icon: 'Grid' } },
    { path: '/routes', component: Routes, meta: { title: 'Routes', icon: 'Share' } },
    { path: '/ratelimits', component: RateLimits, meta: { title: 'Rate limits', icon: 'Timer' } },
    { path: '/circuits', component: Circuits, meta: { title: 'Circuits & health', icon: 'Warning' } },
    { path: '/apikeys', component: ApiKeys, meta: { title: 'API keys', icon: 'Key' } },
    { path: '/calls', component: Calls, meta: { title: 'Call history', icon: 'Tickets' } },
    { path: '/usage', component: Usage, meta: { title: 'Usage & billing', icon: 'Money' } }
  ]
})
