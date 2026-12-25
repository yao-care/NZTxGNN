---
layout: default
title: Ivermectin
parent: Model Prediction Only (L5)
nav_order: 249
evidence_level: L5
indication_count: 9
last_modified_at: 2026-11-24
monitor_inn: "IVERMECTIN"
predicted_indications: ["vulvovaginal candidiasis", "esophageal candidiasis", "anogenital human papillomavirus infection", "vulvovaginitis", "candida glabrata", "congenital candidiasis", "neonatal candidiasis", "postmenopausal atrophic vaginitis", "candidiasis, invasive"]
description: "Ivermectin: predicted new indication Vulvovaginal candidiasis (evidence level L5). In New Zealand: 2 Pharmac Schedule items"
---

# Ivermectin
{: .fs-9 }

Evidence Level: **L5** | Predicted Indications: **9** 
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

## Ivermectin: Vulvovaginal candidiasis
{: .text-alpha }

## One-Sentence Summary

Ivermectin is an antiparasitic originally used to treat strongyloidiasis and onchocerciasis.
The TxGNN model predicts it may be effective for **vulvovaginal candidiasis**,
but there are currently **0 clinical trials** and **0 publications** supporting this direction, so the prediction rests on the model alone.

## Quick Overview

| Item | Content |
|------|------|
| Original Indication | Not recorded in the local data |
| Predicted New Indication | Vulvovaginal candidiasis |
| TxGNN Prediction Score | 0.9995 |
| Evidence Level | L5 |
| New Zealand Market Status | Listed on the Pharmac Pharmaceutical Schedule (2 Community Medicines items) – Medsafe licence status is not included in this data |
| Number of Pharmac Schedule Items | 2 |
| Recommended Decision | Hold |

## Why is This Prediction Reasonable?

According to the Clinical Pharmacology section of the US FDA-approved prescribing information for ivermectin: "In vitro studies using human liver microsomes and recombinant CYP450 enzymes have shown that ivermectin is primarily metabolized by CYP3A4." ([DailyMed: Stromectol (ivermectin) prescribing information, Merck Sharp & Dohme LLC](https://dailymed.nlm.nih.gov/dailymed/lookup.cfm?setid=681888c9-af79-4b7d-ae80-c3f4f6f1effd), label version 2024-09-20; accessed 2026-11-19.) Based on known information, ivermectin is an antiparasitic whose efficacy in strongyloidiasis and onchocerciasis is established. It is generally understood to act on glutamate-gated chloride channels in invertebrates.

Candida is a fungus and lacks these targets, so there is no clear mechanistic reason for ivermectin to work against vulvovaginal candidiasis. The very high score (0.9995) therefore comes from the TxGNN model (deep learning) and may reflect similarities the model learned between related diseases, not biological evidence.

The other top predictions are mostly other candidiasis or vaginitis conditions (esophageal, neonatal, congenital and invasive candidiasis, vulvovaginitis, atrophic vaginitis), plus anogenital HPV infection. None of them has clinical trial evidence, and the few linked papers are false-positive matches. For example, one case report describes disseminated strongyloidiasis after corticosteroid use, and another describes crusted scabies treated with ivermectin in immunocompromised children. Both concern ivermectin's original antiparasitic uses, not candidiasis.

## Clinical Trial Evidence

Currently no related clinical trials registered.

## Literature Evidence

No literature directly supports the top predicted indication. The only publications linked to lower-ranked predictions are below, and neither supports a candidiasis use.

| PMID | Year | Type | Journal | Key Findings |
|------|-----|------|------|---------|
| [35835488](https://pubmed.ncbi.nlm.nih.gov/35835488/) | 2022 | Case report | BMJ Case Reports | Disseminated strongyloidiasis after prolonged corticosteroid treatment; matched to esophageal candidiasis only by association |
| [10098288](https://pubmed.ncbi.nlm.nih.gov/10098288/) | 1999 | Case report | Australasian Journal of Dermatology | Oral ivermectin cleared crusted scabies in two immunocompromised children, one with chronic mucocutaneous candidiasis; this is an antiparasitic use, not candidiasis treatment |

## New Zealand Market Information

<!-- licenses:begin -->

| Pharmacode | Brand | Chemical | Presentation | Fully subsidised |
|------|------|------|------|------|
| 2087057 | Stromectol | Ivermectin | Tab 3 mg | Yes |
| 2726424 | Stromectol | Ivermectin | Tab 3 mg | Yes |

Source: Pharmac Pharmaceutical Schedule, Community Medicines (funding list). These are not Medsafe licences, and Medsafe licence status is not included in this data.

<!-- licenses:end -->

<!-- review:begin nz-pk-20261224-ivermectin-1 -->

## Pharmacokinetics

The pharmacokinetic description below is quoted from the Pharmacokinetics section (12.3) of the US FDA-approved prescribing information for ivermectin. It describes the drug substance itself, not any prediction on this page; the dosage forms and approved uses covered by that label may differ from the products funded in New Zealand.

| Phase | Quoted from the US prescribing information |
|------|------|
| Pharmacokinetics | "Following oral administration of ivermectin, plasma concentrations are approximately proportional to the dose. In two studies, after single 12-mg doses of ivermectin in fasting healthy volunteers (representing a mean dose of 165 mcg/kg), the mean peak plasma concentrations of the major component (H2B1a) were 46.6 (±21.9) (range: 16.4 to 101.1) and 30.6 (±15.6) (range: 13.9 to 68.4) ng/mL, respectively, at approximately 4 hours after dosing." |

Source: [DailyMed: ivermectin prescribing information, DR. REDDY'S LABORATORIES, INC.](https://dailymed.nlm.nih.gov/dailymed/lookup.cfm?setid=4cb062d7-0597-4e92-b2f6-7129a95e9500), label version 2024-11-19; accessed 2026-12-24.

<!-- review:end nz-pk-20261224-ivermectin-1 -->

<!-- review:begin nz-lsmpc-20261225-ivermectin-1 -->

## Approved Indications in New Zealand

The text below is quoted verbatim from section 4.1 Therapeutic indications of the New Zealand data sheet for Stromectol, as published by Medsafe (New Zealand Medicines and Medical Devices Safety Authority). It is the indication approved in New Zealand for that product itself — not a prediction on this page. The data sheet was matched to this page by an exact brand name from the Pharmac Schedule (Medsafe's index lists brand names, not licence numbers); other products containing the same active ingredient may have different approved indications.

> • Treatment of intestinal strongyloidiasis (anguillulosis).
> • Treatment of proven suspected microfilaraemia in patients with lymphatic filariasis caused by Wuchereria bancrofti.

Source: [Stromectol — New Zealand data sheet (Medsafe)](https://www.medsafe.govt.nz/profs/datasheet/s/Stromectoltab.pdf), section 4.1 Therapeutic indications; matched from Pharmac item 2087057; accessed 2026-12-25.

<!-- review:end nz-lsmpc-20261225-ivermectin-1 -->

## Safety Considerations

- **Contraindications (from the TxGNN model (deep learning), not label text; may reflect similarities the model learned between related diseases, not biological evidence)**: Loiasis and filariasis.
- **Drug Interactions**: 100 interactions were identified in total. The main ones rated Moderate are:
  - Aprepitant
  - Clarithromycin
  - Ethanol
  - Cobicistat
  - Deferasirox
  - Warfarin
  - Dicoumarol
  - Fostamatinib
  - Radioiodine (I-123, I-131)
  - Topical abametapir

  Other interactions, including omeprazole, lansoprazole, corticosteroids (prednisone, prednisolone, dexamethasone), H2 blockers and heparin, have no severity rating.
- Use in neonates and very young or low-weight children is not established and would need separate review.

Please refer to the package insert for further safety information.

## Conclusion and Next Steps

**Decision: Hold**

**Rationale:**
The prediction is supported only by the TxGNN score. The few linked papers are false-positive matches.

**To proceed, the following is needed:**
- Mechanism of action data and any evidence of antifungal activity against Candida (for example, in vitro studies)
- Package insert warnings and contraindications from Medsafe, which are required for safety screening
- Preclinical or clinical studies in the proposed indication
- Assessment of route of administration and formulation suitability, since route compatibility has not been evaluated
- A comparison with existing effective antifungal therapies

<!-- review:begin nz-lic-20261106-ivermectin-1 -->

> **Review correction (2026-11-06)**: Originally stated: "Assessment of route of administration and formulation suitability, since route compatibility has not been evaluated / A review of the licensing situation, since both New Zealand authorizations are cancelled" Removed: the number or status of Schedule listings stated here did not match the Pharmac Schedule data (the Pharmaceutical Schedule as of 2026-11-06). The Quick Overview and the table under New Zealand Market Information show the current Pharmac Schedule figures. Source: [Pharmac Pharmaceutical Schedule](https://schedule.pharmac.govt.nz/).

<!-- review:end nz-lic-20261106-ivermectin-1 -->

<!-- review:begin log -->

## Review Log

Below is the review log for this page: statements checked against official Pharmac data (the New Zealand Pharmaceutical Schedule). Corrections are limited to basic factual statements; model predictions, evidence levels, and conclusions were not rewritten. A statement that mechanism-of-action data were not available was replaced with an excerpt from the cited official prescribing information or database.

| Review date | Item | Action | Source |
|------|------|------|------|
| 2026-11-06 | Removed: "A review of the licensing situation, since both New Zealand authorizations are cancelled" | Corrected (revised 2026-11-24; earlier version kept in the record) | [Pharmac Pharmaceutical Schedule](https://schedule.pharmac.govt.nz/) |
| 2026-11-19 | "Currently, detailed mechanism of action data is not available" replaced with a sourced mechanism-of-action statement | Statement that mechanism-of-action data were not available replaced with a sourced excerpt | [DailyMed: Stromectol (ivermectin) prescribing information, Merck Sharp & Dohme LLC](https://dailymed.nlm.nih.gov/dailymed/lookup.cfm?setid=681888c9-af79-4b7d-ae80-c3f4f6f1effd) |
| 2026-12-24 | Pharmacokinetics section added (Pharmacokinetics), quoted from the US FDA-approved prescribing information | Added a sourced section | [DailyMed: ivermectin prescribing information, DR. REDDY'S LABORATORIES, INC.](https://dailymed.nlm.nih.gov/dailymed/lookup.cfm?setid=4cb062d7-0597-4e92-b2f6-7129a95e9500) |
| 2026-12-25 | Section 4.1 Therapeutic indications of the New Zealand data sheet for Stromectol added as a quotation | Added a sourced section | [Stromectol — New Zealand data sheet (Medsafe)](https://www.medsafe.govt.nz/profs/datasheet/s/Stromectoltab.pdf) |

<!-- review:end log -->

## Disclaimer

This content is for research purposes only and does not constitute medical advice.
Clinical validation is required before any clinical application.

---

