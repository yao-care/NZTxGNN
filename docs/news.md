---
layout: default
title: Health News
nav_order: 30
permalink: /news/
has_children: true
description: "Automatically collected health news about the drugs and predicted indications on NZTxGNN"
---

# Health News

<div class="key-takeaway">
Automatically collected health news about the drugs and predicted indications on NZTxGNN. Each page links to the drug report and shows why each article was linked.
</div>

---

## All news

{% assign items = site.news | where_exp: "n", "n.layout != 'id_redirect'" | sort: 'title' %}
{% if items.size == 0 %}
No related news yet.
{% else %}
{% for item in items %}- [{{ item.title }}]({{ item.url | relative_url }})
{% endfor %}
{% endif %}

---

<div class="disclaimer">
<strong>Disclaimer</strong><br>
The news on this page is collected automatically and is for research reference only; it does not constitute medical advice.
</div>
