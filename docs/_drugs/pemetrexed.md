---
layout: default
title: Pemetrexed
parent: Model Prediction Only (L5)
nav_order: 356
evidence_level: L5
indication_count: 3
last_modified_at: 2026-11-19
monitor_inn: "PEMETREXED"
predicted_indications: ["pleural adenomatoid tumor", "pericardium cancer", "iminoglycinuria"]
description: "Pemetrexed: predicted new indication Pleural adenomatoid tumor (evidence level L5). In New Zealand: 5 Pharmac Schedule items"
---

# Pemetrexed
{: .fs-9 }

Evidence Level: **L5** | Predicted Indications: **3** 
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

## Pemetrexed: Pleural adenomatoid tumor
{: .text-alpha }

## One-Sentence Summary

Pemetrexed is an antifolate chemotherapy drug, originally used for non-small cell lung cancer and malignant pleural mesothelioma.
with **7 clinical trials** (1 completed Phase 2 trial that includes the peritoneal site) and **20 publications** currently supporting this direction.

---

## Quick Overview

| Item | Content |
|------|------|
| Original Indication | Not recorded in the local data |
| Predicted New Indication | Pleural adenomatoid tumor |
| TxGNN Prediction Score | 0.9999 |
| Evidence Level | L5 (one completed Phase 2 trial including peritoneal disease; the other trials are early-phase, ongoing or test delivery strategies) |
| New Zealand Market Status | Listed on the Pharmac Pharmaceutical Schedule (5 Community Medicines items) – Medsafe licence status is not included in this data |
| Number of Pharmac Schedule Items | 5 |
| Recommended Decision | Proceed with Guardrails |

---

## Why is This Prediction Reasonable?

According to the Mechanism of Action section of the US FDA-approved prescribing information for pemetrexed: "Pemetrexed is a folate analog metabolic inhibitor that disrupts folate-dependent metabolic processes essential for cell replication. In vitro studies show that pemetrexed inhibits thymidylate synthase (TS), dihydrofolate reductase (DHFR), and glycinamide ribonucleotide formyltransferase (GARFT), which are folate-dependent enzymes involved in the de novo biosynthesis of thymidine and purine nucleotides." ([DailyMed: Pemfexy (pemetrexed) prescribing information, Acacia Pharma, Ltd.](https://dailymed.nlm.nih.gov/dailymed/lookup.cfm?setid=caef07ce-066b-4c48-98dc-974b05ebbbe0), label version 2026-06-18; accessed 2026-11-19.) Based on the evidence reviewed, pemetrexed is a multitargeted antifolate that inhibits thymidylate synthase, DHFR and GARFT, which blocks folate-dependent nucleotide synthesis in rapidly dividing cells.

Its efficacy in pleural mesothelioma is well established. A Phase 3 randomized trial (Vogelzang 2003) showed a survival benefit for pemetrexed plus cisplatin over cisplatin alone. Peritoneal mesothelioma arises from the same mesothelial lining and is histologically and biologically similar, so antifolate sensitivity is plausibly transferable. The drug's original indication list already includes malignant mesothelioma, so this prediction is largely an extension of the treatment site within the same disease.

Peritoneal mesothelioma is rare, and prospective trials specific to it are scarce. Systemic therapy recommendations are mostly extrapolated from pleural mesothelioma trials, and platinum-pemetrexed is used as a first-line option.

---

## Clinical Trial Evidence

| Trial Number | Phase | Status | Enrollment | Key Findings |
|---------|------|------|------|---------|
| [NCT00061477](https://clinicaltrials.gov/study/NCT00061477) | Phase 2 | Completed | 48 | Front-line pemetrexed plus gemcitabine in malignant pleural or peritoneal mesothelioma; the most direct evidence, as it includes the peritoneal site |
| [NCT05001880](https://clinicaltrials.gov/study/NCT05001880) | Phase 2 | Recruiting | 66 | Randomized: carboplatin, pemetrexed and bevacizumab with or without atezolizumab in peritoneal mesothelioma; no results yet |
| [NCT03875144](https://clinicaltrials.gov/study/NCT03875144) | Phase 2 | Suspended | 66 | Randomized: PIPAC plus cisplatin-pemetrexed versus systemic chemotherapy alone as first-line treatment; tests the delivery route |
| [NCT06543069](https://clinicaltrials.gov/study/NCT06543069) | Phase 2 | Recruiting | 28 | Single-arm: sintilimab and bevacizumab with pemetrexed and cisplatin in unresectable peritoneal mesothelioma |
| [NCT06057935](https://clinicaltrials.gov/study/NCT06057935) | Phase 2 | Recruiting | 64 | Randomized: intraperitoneal versus intravenous chemotherapy after cytoreductive surgery and HIPEC; addresses delivery strategy |
| [NCT02535312](https://clinicaltrials.gov/study/NCT02535312) | Phase 1/2 | Active, not recruiting | 30 | TRC102 with cisplatin and pemetrexed in advanced solid tumours; peritoneal mesothelioma is only a minor subset |
| [NCT00402766](https://clinicaltrials.gov/study/NCT00402766) | Phase 1 | Completed | 19 | Cisplatin, pemetrexed and imatinib in malignant mesothelioma; mainly a safety study |

---

## Literature Evidence

| PMID | Year | Type | Journal | Key Findings |
|------|-----|------|------|---------|
| [31287877](https://pubmed.ncbi.nlm.nih.gov/31287877/) | 2019 | Retrospective study | Jpn J Clin Oncol | Efficacy and safety of first-line pemetrexed plus cisplatin in advanced peritoneal mesothelioma |
| [28594258](https://pubmed.ncbi.nlm.nih.gov/28594258/) | 2017 | Retrospective study | Expert Rev Anticancer Ther | Retrospective evaluation of first-line pemetrexed plus cisplatin in peritoneal mesothelioma |
| [21528659](https://pubmed.ncbi.nlm.nih.gov/21528659/) | 2011 | Single-institution series | Tumori | Pemetrexed plus cisplatin in chemotherapy-naive peritoneal mesothelioma patients |
| [41133016](https://pubmed.ncbi.nlm.nih.gov/41133016/) | 2025 | Retrospective comparison | Clin Med Insights Oncol | Pemetrexed-platinum versus gemcitabine-platinum as first-line treatment; pemetrexed-platinum is at the forefront of first-line systemic therapy |
| [39413826](https://pubmed.ncbi.nlm.nih.gov/39413826/) | 2024 | Review | J Natl Compr Canc Netw | Systemic options for peritoneal mesothelioma; recommendations are mostly extrapolated from pleural trials, and first-line options include nivolumab plus ipilimumab or pemetrexed-based chemotherapy |
| [38806763](https://pubmed.ncbi.nlm.nih.gov/38806763/) | 2024 | Multi-centre study | Ann Surg Oncol | Treatment strategies and outcomes in peritoneal mesothelioma |
| [36765620](https://pubmed.ncbi.nlm.nih.gov/36765620/) | 2023 | Review | Cancers | Diagnostic and therapeutic pathway; cytoreductive surgery with HIPEC gives the best survival in selected patients |
| [35407498](https://pubmed.ncbi.nlm.nih.gov/35407498/) | 2022 | Review | J Clin Med | Treatment of peritoneal mesothelioma; surgery plus HIPEC is the preferred initial approach in selected patients |
| [30450291](https://pubmed.ncbi.nlm.nih.gov/30450291/) | 2018 | Review | Transl Lung Cancer Res | Overview of this rare malignancy and its poor prognosis |
| [30809600](https://pubmed.ncbi.nlm.nih.gov/30809600/) | 2018 | Review | Non-coding RNA Res | Gemcitabine and pemetrexed are approved antimetabolites for mesothelioma; non-coding RNAs influence their activity |

---

## New Zealand Market Information

<!-- licenses:begin -->

| Pharmacode | Brand | Chemical | Presentation | Fully subsidised |
|------|------|------|------|------|
| 2532387 | Baxter | Pemetrexed | Inj 1 mg for ECP | Yes |
| 2524619 | Juno Pemetrexed | Pemetrexed | Inj 100 mg vial | Yes |
| 2693917 | Pemetrexed-AFT | Pemetrexed | Inj 100 mg vial | Yes |
| 2524627 | Juno Pemetrexed | Pemetrexed | Inj 500 mg vial | Yes |
| 2693925 | Pemetrexed-AFT | Pemetrexed | Inj 500 mg vial | Yes |

Source: Pharmac Pharmaceutical Schedule, Community Medicines (funding list). These are not Medsafe licences, and Medsafe licence status is not included in this data.

<!-- licenses:end -->

---

<!-- review:begin nz-lsmpc-20261225-pemetrexed-1 -->

## Approved Indications in New Zealand

The text below is quoted verbatim from section 4.1 Therapeutic indications of the New Zealand data sheet for Pemetrexed-AFT, as published by Medsafe (New Zealand Medicines and Medical Devices Safety Authority). It is the indication approved in New Zealand for that product itself — not a prediction on this page. The data sheet was matched to this page by an exact brand name from the Pharmac Schedule (Medsafe's index lists brand names, not licence numbers); other products containing the same active ingredient may have different approved indications.

> Malignant Pleural Mesothelioma
> Pemetrexed-AFT, in combination with cisplatin, is indicated for the treatment of patients with malignant pleural mesothelioma.

Source: [Pemetrexed-AFT — New Zealand data sheet (Medsafe)](https://www.medsafe.govt.nz/profs/datasheet/p/PemetrexedAFTinf.pdf), section 4.1 Therapeutic indications; matched from Pharmac item 2693917; accessed 2026-12-25.

<!-- review:end nz-lsmpc-20261225-pemetrexed-1 -->

## Cytotoxicity

| Item | Content |
|------|------|
| Cytotoxicity Classification | Conventional cytotoxic (antifolate antimetabolite) |
| Emetogenicity Classification | Please refer to the package insert warnings and precautions |
| Monitoring Items | Complete blood count with differential, renal function and liver function |
| Handling Protection | Must follow cytotoxic drug handling regulations |

---

<!-- review:begin nz-pk-20261224-pemetrexed-1 -->

## Pharmacokinetics

The pharmacokinetic description below is quoted from the Pharmacokinetics section (12.3) of the US FDA-approved prescribing information for pemetrexed. It describes the drug substance itself, not any prediction on this page; the dosage forms and approved uses covered by that label may differ from the products funded in New Zealand.

| Phase | Quoted from the US prescribing information |
|------|------|
| Distribution | "Pemetrexed has a steady-state volume of distribution of 16.1 liters. In vitro studies indicated that pemetrexed is 81% bound to plasma proteins." |
| Elimination | "The total systemic clearance of pemetrexed is 91.8 mL/min and the elimination half-life of pemetrexed is 3.5 hours in patients with normal renal function (creatinine clearance of 90 mL/min). As renal function decreases, the clearance of pemetrexed decreases and exposure (AUC) of pemetrexed increases." |
| Metabolism | "Pemetrexed is not metabolized to an appreciable extent." |
| Excretion | "Pemetrexed is primarily eliminated in the urine, with 70% to 90% of the dose recovered unchanged within the first 24 hours following administration. In vitro studies indicated that pemetrexed is a substrate of OAT3 (organic anion transporter 3), a transporter that is involved in the active secretion of pemetrexed." |

Source: [DailyMed: pemetrexed prescribing information, Teva Pharmaceuticals, Inc.](https://dailymed.nlm.nih.gov/dailymed/lookup.cfm?setid=8b660f68-b770-4e0a-b2f9-25e663deecc3), label version 2022-12-01; accessed 2026-12-24.

<!-- review:end nz-pk-20261224-pemetrexed-1 -->

## Safety Considerations

- **Conditions flagged in the knowledge graph** (not taken from label text): kidney disease, impaired renal function, pyoureter, thrombocytopenia, neutropenia, agranulocytosis, anaemia and macrocytic anaemia.
- **Drug Interactions**: The interaction query returned 100 entries; the 20 reviewed are all of Moderate severity. Main groups:
  - Acid suppressants: famotidine, ranitidine, cimetidine.
  - Nephrotoxic or renally cleared agents: amphotericin B (including lipid, liposomal and cholesteryl sulfate forms), vancomycin, kanamycin, neomycin, polymyxin B, levofloxacin, amoxicillin.
  - Aminosalicylates and salicylates: mesalazine, balsalazide, olsalazine, acetylsalicylic acid.
  - Others: metformin, sapropterin.

Package insert warnings and contraindications could not be retrieved. Please refer to the package insert for full safety information.

---

## Conclusion and Next Steps

**Decision: Proceed with Guardrails**

**Rationale:**
Pemetrexed has an established benefit in pleural mesothelioma, and peritoneal mesothelioma is a closely related disease with a plausible shared mechanism. Retrospective series, one completed Phase 2 trial that includes the peritoneal site, and several ongoing randomized or single-arm trials support its use, but no completed peritoneal-specific randomized trial exists.

**To proceed, the following is needed:**
- Medsafe package insert warnings and contraindications, which are currently missing and block safety screening.
- Detailed mechanism of action data to confirm the mechanistic link.
- Results from the ongoing peritoneal mesothelioma trials (NCT05001880, NCT06543069, NCT03875144, NCT06057935).
- Monitoring plan for myelosuppression and renal function, including review of the interacting medicines listed above.

**Other predicted indications, for context:**
- Pleural mesothelioma, pleural epithelioid mesothelioma, pleural sarcomatoid mesothelioma and pleural biphasic mesothelioma are subtypes of the existing indication rather than true repurposing, though the evidence is strongest for the pleural and epithelioid forms.
- Pericardium cancer is a research question only, supported by case reports and a pooled review.
- Pleural adenomatoid tumor, well differentiated papillary mesothelioma, lymphohistiocytoid mesothelioma and iminoglycinuria should be on hold.

<!-- review:begin log -->

## Review Log

Below is the review log for this page: statements checked against official Pharmac data (the New Zealand Pharmaceutical Schedule). Corrections are limited to basic factual statements; model predictions, evidence levels, and conclusions were not rewritten. A statement that mechanism-of-action data were not available was replaced with an excerpt from the cited official prescribing information or database.

| Review date | Item | Action | Source |
|------|------|------|------|
| 2026-11-19 | "Detailed mechanism of action data is not available in the data compiled for this report" replaced with a sourced mechanism-of-action statement | Statement that mechanism-of-action data were not available replaced with a sourced excerpt | [DailyMed: Pemfexy (pemetrexed) prescribing information, Acacia Pharma, Ltd.](https://dailymed.nlm.nih.gov/dailymed/lookup.cfm?setid=caef07ce-066b-4c48-98dc-974b05ebbbe0) |
| 2026-12-24 | Pharmacokinetics section added (Distribution, Elimination, Metabolism, Excretion), quoted from the US FDA-approved prescribing information | Added a sourced section | [DailyMed: pemetrexed prescribing information, Teva Pharmaceuticals, Inc.](https://dailymed.nlm.nih.gov/dailymed/lookup.cfm?setid=8b660f68-b770-4e0a-b2f9-25e663deecc3) |
| 2026-12-25 | Section 4.1 Therapeutic indications of the New Zealand data sheet for Pemetrexed-AFT added as a quotation | Added a sourced section | [Pemetrexed-AFT — New Zealand data sheet (Medsafe)](https://www.medsafe.govt.nz/profs/datasheet/p/PemetrexedAFTinf.pdf) |

<!-- review:end log -->

## Disclaimer

This content is for research purposes only and does not constitute medical advice.
Clinical validation is required before any clinical application.

---

