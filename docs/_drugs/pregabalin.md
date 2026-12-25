---
layout: default
title: Pregabalin
parent: Model Prediction Only (L5)
nav_order: 380
evidence_level: L5
indication_count: 6
last_modified_at: 2026-11-24
monitor_inn: "PREGABALIN"
predicted_indications: ["tendinitis", "myositis fibrosa", "idiopathic granulomatous myositis", "inclusion body myositis", "migraine disorder", "migraine with brainstem aura"]
description: "Pregabalin: predicted new indication Tendinitis (evidence level L5). In New Zealand: 8 Pharmac Schedule items"
---

# Pregabalin
{: .fs-9 }

Evidence Level: **L5** | Predicted Indications: **6** 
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

## Pregabalin: Tendinitis
{: .text-alpha }

## One-Sentence Summary

Pregabalin is originally used for postherpetic neuralgia, fibromyalgia, myofascial pain syndrome and anxiety disorder.
The TxGNN model's top-ranked prediction is **tendinitis**, but no clinical trials and no direct literature support it (**0 clinical trials**; **6 retrieved publications**, none showing that pregabalin treats tendinitis).
The best-supported alternative among the predictions is **migraine disorder** (2 registered trials, several randomized trials in children), which is a research question rather than an established use.

## Quick Overview

| Item | Content |
|------|------|
| Original Indication | Not recorded in the local data |
| Predicted New Indication | Tendinitis |
| TxGNN Prediction Score | 0.9971 |
| Evidence Level | L5 (for tendinitis; mechanistic rationale only, no direct studies) |
| New Zealand Market Status | Listed on the Pharmac Pharmaceutical Schedule (8 Community Medicines items) – Medsafe licence status is not included in this data |
| Number of Pharmac Schedule Items | 8 |
| Recommended Decision | Hold |

## Why is This Prediction Reasonable?

According to the Mechanism of Action section of the US FDA-approved prescribing information for pregabalin: "Pregabalin binds with high affinity to the alpha 2 -delta site (an auxiliary subunit of voltage-gated calcium channels) in central nervous system tissues. Although the mechanism of action of pregabalin has not been fully elucidated, results with genetically modified mice and with compounds structurally related to pregabalin (such as gabapentin) suggest that binding to the alpha 2 -delta subunit may be involved in pregabalin's anti-nociceptive and antiseizure effects in animals." ([DailyMed: Pregabalin Extended Release (pregabalin) prescribing information, ScieGen Pharmaceuticals, INC.](https://dailymed.nlm.nih.gov/dailymed/lookup.cfm?setid=1544a657-353c-47f8-96ac-a63fa78373f0), label version 2022-09-19; accessed 2026-11-19.) In general, pregabalin binds the alpha-2-delta subunit of voltage-gated calcium channels and reduces release of excitatory neurotransmitters. This may relieve neuropathic and nociceptive pain.

The original indications (fibromyalgia, myofascial pain syndrome) are musculoskeletal and neuropathic pain conditions. Tendinitis is a painful musculoskeletal condition, so the model likely links them through shared pain-related features. This is a computational inference only. The retrieved literature does not show that pregabalin treats tendinitis. Two perioperative studies concern postoperative pain after shoulder (rotator cuff) surgery, which is not tendinitis treatment. The remaining papers are case reports, a commentary, or unrelated work.

Other predictions follow the same pattern:
- **Myositis fibrosa** and **idiopathic granulomatous myositis** (score 0.9971): no trials and no literature (L5). Pregabalin has no known effect on the underlying inflammation, so any benefit would be symptomatic.
- **Inclusion body myositis** (0.9952): L5. The one retrieved paper is an unrelated case report.
- **Migraine with brainstem aura** (0.9943): L4. Animal studies show pregabalin inhibits cortical spreading depression, the basis of migraine aura, but there are no clinical trials in this subtype.
- **Migraine disorder** (0.9947): L2, the strongest of the predictions (see below).

## Clinical Trial Evidence

Currently no related clinical trials are registered for tendinitis.

For the better-supported prediction, migraine disorder:

| Trial Number | Phase | Status | Enrollment | Key Findings |
|---------|------|------|------|---------|
| [NCT00447369](https://clinicaltrials.gov/study/NCT00447369) | Phase 3 | Withdrawn | 70 (planned) | Pregabalin vs sodium valproate for migraine prevention (randomized, blinded crossover); withdrawn, so no efficacy data |
| [NCT02747940](https://clinicaltrials.gov/study/NCT02747940) | Phase 4 | Completed | 200 | Brain imaging signatures of chronic pain (chronic migraine and fibromyalgia); not designed to test pregabalin efficacy in migraine |

<!-- review:begin nz-ct-20261224-pregabalin-1 -->

## Registered Trials for the Predicted Indications

The table lists registered clinical trials that name pregabalin and that were found for the predicted indications shown on this page. The entries are reproduced from the registry record (ClinicalTrials.gov); registration is not evidence that the drug works for the indication, and nothing in this table changes the evidence level or the recommendation on this page.

| Predicted indication | Trial | Phase | Status | Enrolment | Start | Completion |
|------|------|------|------|------|------|------|
| migraine disorder | [NCT00447369](https://clinicaltrials.gov/study/NCT00447369) | Phase 3 | Withdrawn | 70 | 2007-05 | 2008-03 |

Source: trial registry records collected for this report (ClinicalTrials.gov); 1 record matched the predicted indications on this page. Checked 2026-12-24.

<!-- review:end nz-ct-20261224-pregabalin-1 -->

## Literature Evidence

For tendinitis, the retrieved publications do not show efficacy:

| PMID | Year | Type | Journal | Key Findings |
|------|-----|------|------|---------|
| [34052386](https://pubmed.ncbi.nlm.nih.gov/34052386/) | 2022 | RCT | Arthroscopy | Perioperative pregabalin gave postoperative pain scores equivalent to interscalene block after rotator cuff repair (surgical analgesia, not tendinitis) |
| [32839073](https://pubmed.ncbi.nlm.nih.gov/32839073/) | 2021 | Retrospective cohort | J Orthop Sci | Analgesic and opioid-sparing effect of pregabalin after rotator cuff repair, with conflicting results in prior studies (not tendinitis) |
| [41017607](https://pubmed.ncbi.nlm.nih.gov/41017607/) | 2025 | Case report | Praxis | Fluoroquinolone-associated disability after ciprofloxacin (tendinopathy as a side effect; not pregabalin treatment) |
| [37051935](https://pubmed.ncbi.nlm.nih.gov/37051935/) | 2023 | Case report | Pain Pract | Posterior femoral cutaneous nerve impingement after a marathon (hamstring tendonitis); not a pregabalin study |

For migraine disorder (selected):

| PMID | Year | Type | Journal | Key Findings |
|------|-----|------|------|---------|
| [37637787](https://pubmed.ncbi.nlm.nih.gov/37637787/) | 2023 | RCT | Iran J Child Neurol | Pregabalin vs sodium valproate for pediatric migraine prophylaxis |
| [26024701](https://pubmed.ncbi.nlm.nih.gov/26024701/) | 2015 | RCT | Acta Med Iran | Pregabalin vs propranolol for prophylaxis of childhood migraine (99 children) |
| [39388181](https://pubmed.ncbi.nlm.nih.gov/39388181/) | 2024 | Network meta-analysis | JAMA Netw Open | Preventive medications in pediatric migraine, including pregabalin |
| [23797675](https://pubmed.ncbi.nlm.nih.gov/23797675/) | 2013 | Systematic review | Cochrane Database Syst Rev | Gabapentin or pregabalin for prophylaxis of episodic migraine in adults |
| [21479703](https://pubmed.ncbi.nlm.nih.gov/21479703/) | 2011 | Follow-up study | J Headache Pain | Efficacy and tolerability of pregabalin as migraine preventive over 3 months |
| [28223480](https://pubmed.ncbi.nlm.nih.gov/28223480/) | 2017 | Preclinical | PNAS | Pregabalin inhibits cortical spreading depression in mice |

## New Zealand Market Information

Approved indication text is not available for these licences.

<!-- review:begin nz-lic-20261106-pregabalin-1 -->

> **Review correction (2026-11-06)**: Originally stated: "All 8 licences are valid, so this drug is currently marketed in this country. Approved indication text is not available for these licences." Removed: the number or status of Schedule listings stated here did not match the Pharmac Schedule data (the Pharmaceutical Schedule as of 2026-11-06). The Quick Overview and the table under New Zealand Market Information show the current Pharmac Schedule figures. Source: [Pharmac Pharmaceutical Schedule](https://schedule.pharmac.govt.nz/).

<!-- review:end nz-lic-20261106-pregabalin-1 -->

<!-- review:begin nz-lic-20261106-pregabalin-2 -->

> **Review correction (2026-11-06)**: Originally stated: "Three further cancelled licences (Lyrica 150 mg and 25 mg, Pregabalin Pfizer 25 mg) are not listed here." Removed: the number or status of Schedule listings stated here did not match the Pharmac Schedule data (the Pharmaceutical Schedule as of 2026-11-06). The Quick Overview and the table under New Zealand Market Information show the current Pharmac Schedule figures. Source: [Pharmac Pharmaceutical Schedule](https://schedule.pharmac.govt.nz/).

<!-- review:end nz-lic-20261106-pregabalin-2 -->

<!-- licenses:begin -->

| Pharmacode | Brand | Chemical | Presentation | Fully subsidised |
|------|------|------|------|------|
| 2534096 | Pregabalin Pfizer | Pregabalin | Cap 150 mg | Yes |
| 2704528 | Lyrica | Pregabalin | Cap 150 mg | Yes |
| 2534053 | Pregabalin Pfizer | Pregabalin | Cap 25 mg | Yes |
| 2704498 | Lyrica | Pregabalin | Cap 25 mg | Yes |
| 2534118 | Pregabalin Pfizer | Pregabalin | Cap 300 mg | Yes |
| 2704536 | Lyrica | Pregabalin | Cap 300 mg | Yes |
| 2534088 | Pregabalin Pfizer | Pregabalin | Cap 75 mg | Yes |
| 2704501 | Lyrica | Pregabalin | Cap 75 mg | Yes |

Source: Pharmac Pharmaceutical Schedule, Community Medicines (funding list). These are not Medsafe licences, and Medsafe licence status is not included in this data.

<!-- licenses:end -->

<!-- review:begin nz-pk-20261224-pregabalin-1 -->

## Pharmacokinetics

The pharmacokinetic description below is quoted from the Pharmacokinetics section (12.3) of the US FDA-approved prescribing information for pregabalin. It describes the drug substance itself, not any prediction on this page; the dosage forms and approved uses covered by that label may differ from the products funded in New Zealand.

| Phase | Quoted from the US prescribing information |
|------|------|
| Absorption | "Pregabalin is absorbed from the small intestine and proximal colon. Pregabalin extended-release tablets absorption is linear and dose proportional." |
| Distribution | "Pregabalin does not bind to plasma proteins. The apparent volume of distribution of pregabalin following oral administration is approximately 0.5 L/kg." |
| Metabolism | "Pregabalin undergoes negligible metabolism in humans. Following a dose of radiolabeled pregabalin, approximately 90% of the administered dose was recovered in the urine as unchanged pregabalin." |
| Excretion | "Pregabalin is eliminated from the systemic circulation primarily by renal excretion as unchanged drug with a mean elimination half-life of 6.3 hours in subjects with normal renal function. Mean renal clearance was estimated to be 67.0 to 80.9 mL/min in young healthy subjects." |

Source: [DailyMed: pregabalin prescribing information, Advagen Pharma Ltd.](https://dailymed.nlm.nih.gov/dailymed/lookup.cfm?setid=2ffee7e7-bfa0-4933-9baf-7df55080816e), label version 2026-02-04; accessed 2026-12-24.

<!-- review:end nz-pk-20261224-pregabalin-1 -->

<!-- review:begin nz-lsmpc-20261225-pregabalin-1 -->

## Approved Indications in New Zealand

The text below is quoted verbatim from section 4.1 Therapeutic indications of the New Zealand data sheet for Lyrica, as published by Medsafe (New Zealand Medicines and Medical Devices Safety Authority). It is the indication approved in New Zealand for that product itself — not a prediction on this page. The data sheet was matched to this page by an exact brand name from the Pharmac Schedule (Medsafe's index lists brand names, not licence numbers); other products containing the same active ingredient may have different approved indications.

> LYRICA (pregabalin) is indicated for the treatment of neuropathic pain in adults.
> LYRICA (pregabalin) is indicated as adjunctive therapy in adults with partial seizures with or without secondary generalisation.

Source: [Lyrica — New Zealand data sheet (Medsafe)](https://www.medsafe.govt.nz/profs/datasheet/l/Lyricacaps.pdf), section 4.1 Therapeutic indications; matched from Pharmac item 2704498; accessed 2026-12-25.

<!-- review:end nz-lsmpc-20261225-pregabalin-1 -->

## Safety Considerations

**Contraindication signals from the knowledge graph (not label text):** anxiety disorder, neurotic disorder, dysthymic disorder, thrombocytopenia, angioedema (including hereditary and ACE-inhibitor-type forms), myopathy and other muscle diseases (including rhabdomyolysis and familial periodic paralysis), nodular fasciitis, impaired renal function, and atrioventricular block. The graph's contraindication for anxiety disorder conflicts with its own indication edge for the same condition, so these edges should be verified against the label. The muscle-disease signals are particularly relevant to the predicted myositis indications.

**Drug interactions:** 100 interactions were found. Major interactions include:
- Morphine (including liposomal morphine): additive central nervous system and respiratory depression.

Moderate interactions include pioglitazone, rosiglitazone, troglitazone, difenoxin, diphenoxylate, dronabinol, nabilone, metoclopramide, opium and sibutramine.

**Other signals from the literature:** sexual dysfunction (PMID 30001248), sedation, and apnea risk when combined with opioids (PMID 28734941).

Package insert warnings and contraindications were not available and should be reviewed before any further step.

## Conclusion and Next Steps

**Decision: Hold**

**Rationale:**
The top prediction (tendinitis) rests on a computational score alone. No trials exist, and the literature does not show that pregabalin treats tendinitis. Migraine disorder (L2) is the only prediction with some clinical support and could be considered separately as a research question.

**To proceed, the following is needed:**
- Package insert warnings and contraindications from Medsafe, to enable safety screening
- Detailed mechanism-of-action data from DrugBank
- For tendinitis: controlled clinical studies directly testing pregabalin
- For migraine: adult, placebo-controlled confirmatory trials
- Review of the knowledge-graph contraindications (especially myopathy, renal impairment, angioedema) against the label

<!-- review:begin nz-lic-20261106-pregabalin-3 -->

> **Review correction (2026-11-06)**: Originally stated: "For migraine: adult, placebo-controlled confirmatory trials / Clarification of the regulatory pathway, given that this drug is marketed with 8 valid licences of 8" Removed: the number or status of Schedule listings stated here did not match the Pharmac Schedule data (the Pharmaceutical Schedule as of 2026-11-06). The Quick Overview and the table under New Zealand Market Information show the current Pharmac Schedule figures. Source: [Pharmac Pharmaceutical Schedule](https://schedule.pharmac.govt.nz/).

<!-- review:end nz-lic-20261106-pregabalin-3 -->

<!-- review:begin log -->

## Review Log

Below is the review log for this page: statements checked against official Pharmac data (the New Zealand Pharmaceutical Schedule). Corrections are limited to basic factual statements; model predictions, evidence levels, and conclusions were not rewritten. A statement that mechanism-of-action data were not available was replaced with an excerpt from the cited official prescribing information or database.

| Review date | Item | Action | Source |
|------|------|------|------|
| 2026-11-06 | Removed: "All 8 licences are valid, so this drug is currently marketed in this country" | Corrected (revised 2026-11-24; earlier version kept in the record) | [Pharmac Pharmaceutical Schedule](https://schedule.pharmac.govt.nz/) |
| 2026-11-06 | Removed: "Three further cancelled licences (Lyrica 150 mg and 25 mg, Pregabalin Pfizer 25 mg) are not listed here" | Corrected (revised 2026-11-24; earlier version kept in the record) | [Pharmac Pharmaceutical Schedule](https://schedule.pharmac.govt.nz/) |
| 2026-11-06 | Removed: "Clarification of the regulatory pathway, given that this drug is marketed with 8 valid licences of 8" | Corrected (revised 2026-11-24; earlier version kept in the record) | [Pharmac Pharmaceutical Schedule](https://schedule.pharmac.govt.nz/) |
| 2026-11-19 | "Detailed mechanism-of-action data is not available in the data compiled for this report" replaced with a sourced mechanism-of-action statement | Statement that mechanism-of-action data were not available replaced with a sourced excerpt | [DailyMed: Pregabalin Extended Release (pregabalin) prescribing information, ScieGen Pharmaceuticals, INC.](https://dailymed.nlm.nih.gov/dailymed/lookup.cfm?setid=1544a657-353c-47f8-96ac-a63fa78373f0) |
| 2026-12-24 | Pharmacokinetics section added (Absorption, Distribution, Metabolism, Excretion), quoted from the US FDA-approved prescribing information | Added a sourced section | [DailyMed: pregabalin prescribing information, Advagen Pharma Ltd.](https://dailymed.nlm.nih.gov/dailymed/lookup.cfm?setid=2ffee7e7-bfa0-4933-9baf-7df55080816e) |
| 2026-12-24 | Registered trials for the predicted indications listed (1 record), quoted from the trial registry entries | Added a sourced section | [ClinicalTrials.gov](https://clinicaltrials.gov/) |
| 2026-12-25 | Section 4.1 Therapeutic indications of the New Zealand data sheet for Lyrica added as a quotation | Added a sourced section | [Lyrica — New Zealand data sheet (Medsafe)](https://www.medsafe.govt.nz/profs/datasheet/l/Lyricacaps.pdf) |

<!-- review:end log -->

## Disclaimer

This content is for research purposes only and does not constitute medical advice.
Clinical validation is required before any clinical application.

---

