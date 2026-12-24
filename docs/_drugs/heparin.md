---
layout: default
title: Heparin
parent: Model Prediction Only (L5)
nav_order: 223
drugbank_id: DB01109
evidence_level: L5
indication_count: 2
last_modified_at: 2026-11-24
monitor_inn: "Heparin"
predicted_indications: ["thrombophilia due to protein C deficiency, autosomal recessive", "primary release disorder of platelets"]
description: "Heparin: predicted new indication Thrombophilia due to protein C deficiency, autosomal recessive (evidence level L5). In New Zealand: 5 Pharmac Schedule items"
---

# Heparin
{: .fs-9 }

Evidence Level: **L5** | Predicted Indications: **2** 
{: .fs-6 .fw-300 }

---

## Table of Contents
{: .no_toc .text-delta }

1. TOC
{:toc}

---

<div id="pharmacist" markdown="1">

## Pharmacist Assessment Report

</div>

## Heparin: Thrombophilia due to protein C deficiency, autosomal recessive
{: .text-alpha }

## One-Sentence Summary

Heparin is an injectable anticoagulant, originally used for pulmonary embolism, disseminated intravascular coagulation and purpura fulminans.
The TxGNN model predicts it may be useful for **thrombophilia due to protein C deficiency, autosomal recessive**,
but there are currently **0 clinical trials** and **0 publications** supporting this specific indication, so the prediction rests on the model alone.

## Quick Overview

| Item | Content |
|------|------|
| Original Indication | Not recorded in the local data |
| Predicted New Indication | Thrombophilia due to protein C deficiency, autosomal recessive |
| TxGNN Prediction Score | 0.9929 |
| Evidence Level | L5 |
| New Zealand Market Status | Listed on the Pharmac Pharmaceutical Schedule (5 Community Medicines items) – Medsafe licence status is not included in this data |
| Number of Pharmac Schedule Items | 5 |
| Recommended Decision | Hold |

## Why is This Prediction Reasonable?

According to the Mechanism of Action section of the US FDA-approved prescribing information for heparin: "Heparin interacts with the naturally occurring plasma protein, antithrombin III, to induce a conformational change, which markedly enhances the serine protease activity of antithrombin III, thereby inhibiting the activated coagulation factors involved in the closing sequence, particularly Xa and IIa. Small amounts of heparin inhibit Factor Xa, and larger amounts inhibit thrombin (Factor IIa)." ([DailyMed: Heparin Sodium And Dextrose (heparin sodium) prescribing information, Hospira, Inc.](https://dailymed.nlm.nih.gov/dailymed/lookup.cfm?setid=eede8a0c-5ae6-4166-84b3-12081405f08e), label version 2026-05-25; accessed 2026-11-19.) Based on general knowledge, heparin enhances the activity of antithrombin (SERPINC1), which in turn inhibits thrombin and factor Xa. This suppresses clot formation.

Severe congenital protein C deficiency causes a hypercoagulable state. Its typical complication is purpura fulminans, which is already among heparin's original indications. This biological link makes the prediction plausible: an anticoagulant that works through antithrombin could help control clotting when the protein C pathway is missing.

However, no trials or literature specific to this indication were found. The high TxGNN score is a computational prediction only. Standard care relies on protein C concentrate plus anticoagulation, so heparin's likely role is as adjunct or bridging therapy, which would need to be confirmed against clinical guidelines.

*Note: a second predicted indication, primary release disorder of platelets (score 0.9906), was reviewed. It is not supported. Heparin is an anticoagulant that may worsen bleeding tendency and can cause heparin-induced thrombocytopenia. The retrieved literature was general and did not show heparin treating this disorder.*

## Clinical Trial Evidence

Currently no related clinical trials registered.

## Literature Evidence

Currently no related literature available for the leading predicted indication.

<!-- review:begin nz-lic-20261106-heparin-1 -->

> **Review correction (2026-11-06)**: Originally stated: "All 6 licences are valid, and no approved indication text is recorded." Removed: the number or status of Schedule listings stated here did not match the Pharmac Schedule data (the Pharmaceutical Schedule as of 2026-11-06). The Quick Overview and the table under New Zealand Market Information show the current Pharmac Schedule figures. Source: [Pharmac Pharmaceutical Schedule](https://schedule.pharmac.govt.nz/).

<!-- review:end nz-lic-20261106-heparin-1 -->

## New Zealand Market Information

<!-- licenses:begin -->

| Pharmacode | Brand | Chemical | Presentation | Fully subsidised |
|------|------|------|------|------|
| 2339897 | Pfizer | Heparin sodium | Inj 1,000 iu per ml, 5 ml ampoule | Yes |
| 2717840 | Wockhardt | Heparin sodium | Inj 10 iu per ml, 5 ml ampoule (flushing solution) | Yes |
| 333085 | Hospira | Heparin sodium | Inj 25,000 iu per ml, 0.2 ml | Yes |
| 2034255 | Hospira | Heparin sodium | Inj 5,000 iu per ml, 1 ml | Yes |
| 2339889 | Pfizer | Heparin sodium | Inj 5,000 iu per ml, 5 ml ampoule | Yes |

Source: Pharmac Pharmaceutical Schedule, Community Medicines (funding list). These are not Medsafe licences, and Medsafe licence status is not included in this data.

<!-- licenses:end -->

<!-- review:begin nz-pk-20261224-heparin-1 -->

## Pharmacokinetics

The pharmacokinetic description below is quoted from the Pharmacokinetics section (12.3) of the US FDA-approved prescribing information for heparin (listed in the United States as heparin sodium). It describes the drug substance itself, not any prediction on this page; the dosage forms and approved uses covered by that label may differ from the products funded in New Zealand.

| Phase | Quoted from the US prescribing information |
|------|------|
| Absorption | "Heparin is not absorbed through the gastrointestinal tract and therefore administered via parenteral route. Peak plasma concentration and the onset of action are achieved immediately after intravenous administration." |
| Distribution | "Heparin is highly bound to antithrombin, fibrinogens, globulins, serum proteases and lipoproteins. The volume of distribution is 0.07 L/kg." |
| Excretion | "Heparin is mainly cleared from the circulation by liver and reticuloendothelial cells mediated uptake into extravascular space. Heparin undergoes biphasic clearance, a) rapid saturable clearance (zero‑order process due to binding to proteins, endothelial cells and macrophages) and b) slower first order elimination." |

Source: [DailyMed: heparin sodium prescribing information, Hospira, Inc.](https://dailymed.nlm.nih.gov/dailymed/lookup.cfm?setid=32e34077-aff1-4ec7-f9b0-b8e240768fb8), label version 2026-11-24; accessed 2026-12-24.

<!-- review:end nz-pk-20261224-heparin-1 -->

## Safety Considerations

Package insert warnings and contraindications were not available for this report; please refer to the package insert for safety information.

- **Contraindications suggested by the knowledge graph** (not label text): liver failure, thrombocytopenia, heparin-induced thrombocytopenia, haemophilia and other blood coagulation diseases, antithrombin III deficiency, Glanzmann thrombasthenia and qualitative platelet defects, intracranial or intracerebral haemorrhage, placental abruption, active peptic ulcer disease, ulcerative colitis and inflammatory bowel disease, infective endocarditis, diabetic or hypertensive retinopathy and other retinal disease, osteoporosis, biliary tract disease and obstructive jaundice.
- **Drug interactions**: the interaction query returned two pharmacological targets rather than drug-drug interactions: antithrombin (SERPINC1), the intended anticoagulant target, and the SARS-CoV-2 Spike glycoprotein, to which heparin binds.

## Conclusion and Next Steps

**Decision: Hold**

**Rationale:**
The only support for this indication is a model prediction (L5) with no trials or literature. Safety documentation is also missing.

**To proceed, the following is needed:**
- Clinical evidence for heparin in protein C deficiency (case series, guidelines, or trials), and its role relative to protein C concentrate
- Mechanism of action data (e.g., from DrugBank)
- Medsafe package insert warnings and contraindications
- Clarification of the regulatory pathway
- A bleeding-risk and monitoring plan for use in this population

<!-- review:begin nz-lic-20261106-heparin-2 -->

> **Review correction (2026-11-06)**: Originally stated: "Clarification of the regulatory pathway, since all 6 New Zealand licences are valid" Removed: the number or status of Schedule listings stated here did not match the Pharmac Schedule data (the Pharmaceutical Schedule as of 2026-11-06). The Quick Overview and the table under New Zealand Market Information show the current Pharmac Schedule figures. Source: [Pharmac Pharmaceutical Schedule](https://schedule.pharmac.govt.nz/).

<!-- review:end nz-lic-20261106-heparin-2 -->

<!-- review:begin log -->

## Review Log

Below is the review log for this page: statements checked against official Pharmac data (the New Zealand Pharmaceutical Schedule). Corrections are limited to basic factual statements; model predictions, evidence levels, and conclusions were not rewritten. A statement that mechanism-of-action data were not available was replaced with an excerpt from the cited official prescribing information or database.

| Review date | Item | Action | Source |
|------|------|------|------|
| 2026-11-06 | Removed: "All 6 licences are valid, and no approved indication text is recorded" | Corrected (revised 2026-11-24; earlier version kept in the record) | [Pharmac Pharmaceutical Schedule](https://schedule.pharmac.govt.nz/) |
| 2026-11-06 | Removed: "since all 6 New Zealand licences are valid" | Corrected (revised 2026-11-24; earlier version kept in the record) | [Pharmac Pharmaceutical Schedule](https://schedule.pharmac.govt.nz/) |
| 2026-11-19 | "Detailed mechanism of action data is not available in the data compiled for this report" replaced with a sourced mechanism-of-action statement | Statement that mechanism-of-action data were not available replaced with a sourced excerpt | [DailyMed: Heparin Sodium And Dextrose (heparin sodium) prescribing information, Hospira, Inc.](https://dailymed.nlm.nih.gov/dailymed/lookup.cfm?setid=eede8a0c-5ae6-4166-84b3-12081405f08e) |
| 2026-12-24 | Pharmacokinetics section added (Absorption, Distribution, Excretion), quoted from the US FDA-approved prescribing information | Added a sourced section | [DailyMed: heparin sodium prescribing information, Hospira, Inc.](https://dailymed.nlm.nih.gov/dailymed/lookup.cfm?setid=32e34077-aff1-4ec7-f9b0-b8e240768fb8) |

<!-- review:end log -->

## Disclaimer

This content is for research purposes only and does not constitute medical advice.
Clinical validation is required before any clinical application.

---

